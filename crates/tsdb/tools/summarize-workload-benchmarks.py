#!/usr/bin/env python3
"""Summarize benchfmt epochs: median and spread per benchmark and unit."""
import collections
import statistics
import sys

runs = collections.defaultdict(lambda: collections.defaultdict(list))
order = []
for line in open(sys.argv[1]):
    if not line.startswith("Benchmark"):
        continue
    fields = line.split()
    name = fields[0][len("Benchmark"):].removesuffix("-1")
    if name not in runs:
        order.append(name)
    runs[name]["iterations"].append(float(fields[1]))
    for value, unit in zip(fields[2::2], fields[3::2]):
        runs[name][unit].append(float(value))


def fmt_ns(v):
    for scale, unit in ((1e9, "s"), (1e6, "ms"), (1e3, "µs")):
        if v >= scale:
            return f"{v / scale:.3g} {unit}"
    return f"{v:.3g} ns"


def fmt_bytes(v):
    for scale, unit in ((1 << 30, "GiB"), (1 << 20, "MiB"), (1 << 10, "KiB")):
        if v >= scale:
            return f"{v / scale:.3g} {unit}"
    return f"{v:.0f} B"


print("| Benchmark | n | median ns/op | range (min–max) | p50 | p99 | throughput | B/op | allocs/op | peak heap |")
print("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
for name in order:
    r = runs[name]
    ns = r["ns/op"]
    median = statistics.median(ns)
    spread = f"{fmt_ns(min(ns))}–{fmt_ns(max(ns))}"
    p50 = fmt_ns(statistics.median(r["p50-ns/op"])) if r["p50-ns/op"] else ""
    p99 = fmt_ns(statistics.median(r["p99-ns/op"])) if r["p99-ns/op"] else ""
    throughput = ""
    for unit, label in (("samples/op", "samples/s"), ("head-samples/op", "samples/s"), ("series/op", "series/s")):
        if r[unit] and r[unit][0] > 0:
            throughput = f"{r[unit][0] / median * 1e9 / 1e6:.3g} M {label}"
            break
    print(
        f"| {name} | {len(ns)} | {fmt_ns(median)} | {spread} | {p50} | {p99} | {throughput} | "
        f"{fmt_bytes(statistics.median(r['B/op']))} | {statistics.median(r['allocs/op']):.0f} | "
        f"{fmt_bytes(max(r['peak-B/op']))} |"
    )
