#!/usr/bin/env bash
# Verifies PROM-116 one-way dependency boundaries and distributed role isolation:
# - Workspace members under crates/ and monolith/ must not depend on distributed/.
# - Workspace members under crates/ and monolith/ must not depend on cloud object-store SDKs.
# - Slim distributed role crates and single-feature `prometheus-distributed` builds must not
#   pull unrelated heavy dependencies (for example DataFusion, Vortex, or object_store in router,
#   or DataFusion/PromQL in ingester).

set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

cargo metadata --format-version 1 --all-features | python3 -c '
import json, os, subprocess, sys

meta = json.load(sys.stdin)
ws_root = os.path.realpath(meta["workspace_root"])
packages = {p["id"]: p for p in meta["packages"]}
ws_members = set(meta["workspace_members"])

forbidden_external = {
    "aws-sdk-s3",
    "google-cloud-storage",
    "azure_storage_blobs",
}

# DataFusion depends on object_store unconditionally for its core trait and
# local filesystem layer, so allow the base crate and forbid its cloud backend
# features instead.
forbidden_features = {
    "object_store": {
        "aws",
        "aws-base",
        "azure",
        "azure-base",
        "cloud",
        "cloud-base",
        "gcp",
        "gcp-base",
        "http",
        "http-base",
    },
}

def cargo_tree_lines(*args):
    return subprocess.check_output(
        ["cargo", "tree", *args, "--target", "all", "--prefix", "none"],
        text=True,
    ).splitlines()

def rel_manifest_dir(pkg):
    rel = os.path.relpath(os.path.realpath(pkg["manifest_path"]), ws_root)
    return rel.replace("\\", "/")

distributed_ids = {
    pid for pid in ws_members
    if rel_manifest_dir(packages[pid]).startswith("distributed/")
}

guarded_ids = [
    pid for pid in ws_members
    if rel_manifest_dir(packages[pid]).startswith(("crates/", "monolith/"))
]

nodes = {n["id"]: n["dependencies"] for n in meta["resolve"]["nodes"]}

errors = []
for root in guarded_ids:
    root_name = packages[root]["name"]
    seen = set()
    feature_checked = set()
    stack = list(nodes.get(root, []))
    while stack:
        dep = stack.pop()
        if dep in seen:
            continue
        seen.add(dep)
        dep_name = packages[dep]["name"]
        if dep in distributed_ids:
            errors.append(f"{root_name} must not depend on distributed crate {dep_name}")
        if dep_name in forbidden_external:
            errors.append(f"{root_name} must not depend on cloud object-store SDK {dep_name}")
        if dep_name in forbidden_features:
            feature_checked.add(dep_name)
        stack.extend(nodes.get(dep, []))

    if feature_checked:
        # Resolve features per guarded crate with cargo tree because workspace-wide
        # cargo metadata unifies features across distributed/ and core crates.
        bad_by_crate = {}
        for line in cargo_tree_lines("-p", root_name, "--all-features", "--format", "{p}\t{f}"):
            if "\t" not in line:
                continue
            pkg_spec, feat_str = line.removesuffix(" (*)").split("\t", 1)
            dep_name = pkg_spec.split(" ", 1)[0]
            if dep_name not in feature_checked:
                continue
            enabled = {f.strip() for f in feat_str.split(",") if f.strip()}
            bad = enabled & forbidden_features[dep_name]
            if bad:
                bad_by_crate.setdefault(dep_name, set()).update(bad)
        for dep_name, bad in sorted(bad_by_crate.items()):
            feats = ", ".join(sorted(bad))
            errors.append(
                f"{root_name} must not enable cloud features on {dep_name}: {feats}"
            )

# Per-role normal-dependency boundaries inside distributed/. Resolved with `cargo tree`
# rather than `cargo metadata` so workspace-wide feature unification does not leak across crates.
router_forbidden = {
    "datafusion",
    "object_store",
    "prometheus-vortex",
    "promql-engine",
    "promql-parser",
    "vortex",
} | forbidden_external

ingester_forbidden = {
    "datafusion",
    "promql-engine",
    "promql-parser",
}

distributed_role_forbidden = {
    "prometheus-router": router_forbidden,
    # Checked automatically once `distributed/ingester` (#23) joins the workspace.
    "prometheus-ingester": ingester_forbidden,
}

cli_feature_forbidden = {
    "router": router_forbidden,
    # Checked automatically once `ingester` (#23) wires dependencies.
    "ingester": ingester_forbidden,
}

def check_tree_forbidden(label, tree_args, forbidden):
    found = set()
    for line in cargo_tree_lines(*tree_args, "--edges", "normal", "--format", "{p}"):
        dep_name = line.split(" ", 1)[0]
        if dep_name in forbidden:
            found.add(dep_name)
    for dep_name in sorted(found):
        errors.append(f"{label} must not depend on {dep_name}")

ws_names = {packages[pid]["name"] for pid in ws_members}
checked_roles = 0
for crate_name, forbidden in sorted(distributed_role_forbidden.items()):
    if crate_name not in ws_names:
        continue
    check_tree_forbidden(crate_name, ["-p", crate_name, "--all-features"], forbidden)
    checked_roles += 1

cli_pkg = next(
    (
        packages[pid]
        for pid in ws_members
        if packages[pid]["name"] == "prometheus-distributed"
    ),
    None,
)
checked_cli_features = 0
if cli_pkg is not None:
    cli_features = cli_pkg["features"]
    for feat, forbidden in sorted(cli_feature_forbidden.items()):
        # Skip empty placeholder features so the printed count stays accurate.
        if feat in cli_features and not cli_features[feat]:
            continue
        check_tree_forbidden(
            f"prometheus-distributed (--no-default-features --features {feat})",
            ["-p", "prometheus-distributed", "--no-default-features", "--features", feat],
            forbidden,
        )
        checked_cli_features += 1
else:
    errors.append("missing expected workspace crate prometheus-distributed")

if errors:
    for err in errors:
        print(f"ERROR: {err}", file=sys.stderr)
    sys.exit(1)

print(
    f"OK: checked {len(guarded_ids)} monolith/core workspace crate(s), "
    f"{checked_roles} distributed role crate(s), and "
    f"{checked_cli_features} prometheus-distributed feature build(s)."
)
'
