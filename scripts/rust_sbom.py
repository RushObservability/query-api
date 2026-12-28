"""Write a CycloneDX inventory of the crates selected for one release target."""
import argparse
import json
import re
import subprocess
import tomllib
from pathlib import Path
from urllib.parse import quote
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
TARGETS = {"amd64": "x86_64-unknown-linux-gnu", "arm64": "aarch64-unknown-linux-gnu"}
CRATES_IO = "registry+https://github.com/rust-lang/crates.io-index"


def inventory(version, target, packages, tree):
    locked = {}
    for package in packages:
        key = package["name"], package["version"]
        if key in locked:
            raise ValueError(f"Ambiguous package sources for {key}")
        locked[key] = package

    root = ("rush-api", version)
    if root not in locked or "source" in locked[root]:
        raise ValueError("Release version does not match the locked application")
    app = {"type": "application", "name": root[0], "version": version,
           "bom-ref": f"rush-api@{version}",
           "properties": [{"name": "cargo:target", "value": target},
                          {"name": "cargo:features", "value": "oss"}]}
    components = {}
    edges = {app["bom-ref"]: set()}
    parents = []
    # Cargo can elide an already displayed subtree with (*). Keep the edge
    # from this parent and reuse the dependencies recorded on the first visit.
    for line in tree.splitlines():
        match = re.fullmatch(r"(\d+)\|([\w-]+) v(\S+)(.*)", line)
        if not match:
            raise ValueError(f"Unrecognized cargo tree line: {line}")
        depth, name, ver, suffix = match.groups()
        depth = int(depth)
        if depth == 0:
            if parents or (name, ver) != root:
                raise ValueError("Unexpected cargo tree root")
            parents.append(app["bom-ref"])
            continue
        if depth > len(parents) or not re.fullmatch(r"( \(proc-macro\))?( \(\*\))?", suffix):
            raise ValueError(f"Unexpected cargo tree entry: {line}")
        package = locked.get((name, ver), {})
        checksum = package.get("checksum", "")
        if package.get("source") != CRATES_IO or not re.fullmatch("[0-9a-f]{64}", checksum):
            raise ValueError(f"Missing crates.io source or checksum for {name} {ver}")
        ref = f"pkg:cargo/{name}@{quote(ver, safe='')}"
        components[ref] = {"type": "library", "name": name, "version": ver,
                           "bom-ref": ref, "purl": ref,
                           "hashes": [{"alg": "SHA-256", "content": checksum}]}
        edges.setdefault(ref, set())
        edges[parents[depth - 1]].add(ref)
        parents[depth:] = [ref]

    if not components:
        raise ValueError("No Rust dependencies found")
    # actions/attest uses the serial number to recognize CycloneDX documents.
    return {"bomFormat": "CycloneDX", "specVersion": "1.6", "version": 1,
            "serialNumber": uuid4().urn,
            "metadata": {"component": app},
            "components": [components[key] for key in sorted(components)],
            "dependencies": [{"ref": key, "dependsOn": sorted(edges[key])} for key in sorted(edges)]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--arch", choices=TARGETS, required=True)
    parser.add_argument("--version", required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    target = TARGETS[args.arch]
    with (ROOT / "Cargo.lock").open("rb") as lock:
        packages = tomllib.load(lock)["package"]
    # Match the Dockerfile feature set. Exclude dev dependencies before
    # resolving features, rather than filtering the full metadata afterwards.
    tree = subprocess.check_output([
        "cargo", "tree", "--locked", "--target", target, "--no-default-features",
        "--features", "oss", "--edges", "normal,build", "--prefix", "depth",
        "--format", "|{p}", "--charset", "ascii", "--color", "never",
    ], cwd=ROOT, text=True)
    bom = inventory(args.version, target, packages, tree)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    path = args.output_dir / f"rush-api-v{args.version}-linux-{args.arch}.cargo.cdx.json"
    path.write_text(json.dumps(bom, indent=2) + "\n", encoding="utf-8")
    print(f"{path}: {len(bom['components'])} Rust dependencies")


if __name__ == "__main__":
    main()
