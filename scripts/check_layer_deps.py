#!/usr/bin/env python3
"""Layer gate: no package under `crates/` may reach a package under `apps/`.

Reads `cargo metadata --format-version 1`, builds the dependency graph of local (path)
packages from the resolved graph (normal, dev and build edges) and walks it from every
platform package, so `crates/A -> bridge/X -> apps/B` is caught as well as direct edges.
Workspace members outside `crates/` and `apps/` are rejected as unclassified.
Exits 1 and prints every offending chain on a violation, 0 otherwise.

  python3 scripts/check_layer_deps.py [--manifest-path path/to/Cargo.toml]
"""
import argparse
import collections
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
    cmd = ["cargo", "metadata", "--format-version", "1"]
    if args.manifest_path:
        cmd += ["--manifest-path", args.manifest_path]
    meta = json.loads(subprocess.run(cmd, check=True, capture_output=True, text=True).stdout)
    root = pathlib.Path(meta["workspace_root"]).resolve()

    # Registry and git packages cannot depend on local paths, so only path packages matter.
    local = {p["id"]: p for p in meta["packages"] if p["source"] is None}
    layers = {pid: layer(root, p["manifest_path"]) for pid, p in local.items()}
    graph = collections.defaultdict(list)
    for node in (n for n in meta["resolve"]["nodes"] if n["id"] in local):
        for dep in (d for d in node["deps"] if d["pkg"] in local):
            kinds = "+".join(sorted({k["kind"] or "normal" for k in dep["dep_kinds"]}))
            graph[node["id"]].append((dep["pkg"], kinds))

    def name(pid):
        return local[pid]["name"]

    violations = [
        f"unclassified workspace member {name(m)} (must live under crates/ or apps/)"
        for m in meta["workspace_members"]
        if layers[m] is None
    ]
    platform = sorted((pid for pid, lyr in layers.items() if lyr == "crates"), key=name)
    apps = [pid for pid, lyr in layers.items() if lyr == "apps"]
    for start in platform:
        parent = {start: None}
        queue = collections.deque([start])
        while queue:
            cur = queue.popleft()
            for nxt, kinds in [(n, k) for n, k in graph[cur] if n not in parent]:
                parent[nxt] = (cur, kinds)
                if layers[nxt] == "apps":
                    hops, at = [], nxt
                    while parent[at]:
                        prev, k = parent[at]
                        hops.append(f" -> {name(at)} ({k})")
                        at = prev
                    violations.append(name(start) + "".join(reversed(hops)))
                else:
                    queue.append(nxt)

    if violations:
        print("crates/* -> apps/* dependency paths are forbidden:", file=sys.stderr)
        for v in violations:
            print(f"  {v}", file=sys.stderr)
        sys.exit(1)
    print(f"layer gate OK: {len(platform)} platform crates, {len(apps)} apps, 0 crates->apps edges")


if __name__ == "__main__":
    main()
