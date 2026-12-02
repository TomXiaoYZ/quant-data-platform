#!/usr/bin/env python3
"""Layer gate: no package under `crates/` may depend on a package under `apps/`.

Reads `cargo metadata --no-deps --format-version 1` and checks normal, dev and build
dependencies of every platform package. Exits 1 and prints each offending edge on a
violation, 0 otherwise.

  python3 scripts/check_layer_deps.py [--manifest-path path/to/Cargo.toml]
"""
import argparse
import json
import pathlib
import subprocess
import sys


def layer(root, path):
    """`crates` or `apps` for paths inside those workspace directories, else None."""
    p = pathlib.Path(path).resolve()
    top = p.relative_to(root).parts[0] if p.is_relative_to(root) else None
    return top if top in ("crates", "apps") else None


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--manifest-path")
    args = ap.parse_args()
    cmd = ["cargo", "metadata", "--no-deps", "--format-version", "1"]
    if args.manifest_path:
        cmd += ["--manifest-path", args.manifest_path]
    meta = json.loads(subprocess.run(cmd, check=True, capture_output=True, text=True).stdout)
    root = pathlib.Path(meta["workspace_root"]).resolve()

    layers = {p["name"]: layer(root, p["manifest_path"]) for p in meta["packages"]}
    apps = {name for name, lyr in layers.items() if lyr == "apps"}
    violations = []
    for pkg in meta["packages"]:
        if layers[pkg["name"]] != "crates":
            continue
        for dep in pkg["dependencies"]:
            to_apps = dep["name"] in apps or ("path" in dep and layer(root, dep["path"]) == "apps")
            if to_apps:
                kind = dep["kind"] or "normal"
                violations.append(f"{pkg['name']} -> {dep['name']} ({kind})")

    platform = sorted(n for n, lyr in layers.items() if lyr == "crates")
    if violations:
        print("crates/* -> apps/* dependency edges are forbidden:", file=sys.stderr)
        for edge in violations:
            print(f"  {edge}", file=sys.stderr)
        sys.exit(1)
    print(f"layer gate OK: {len(platform)} platform crates, {len(apps)} apps, 0 crates->apps edges")


if __name__ == "__main__":
    main()
