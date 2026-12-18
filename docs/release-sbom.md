# Release inventories

Each release keeps the image SPDX JSON and adds two CycloneDX 1.6 files. Use the image inventory for runtime packages such as OpenSSL. Use the Rust inventories to identify affected crates, including build dependencies that may be absent from the final image.

Each native Linux runner uses the release toolchain, the locked dependency tree and the same `oss` features as the Dockerfile. The inventory includes normal and build dependencies, package URLs, dependency edges and the crate archive SHA-256 checksums from Cargo.lock. It excludes dev-only packages. It describes the build graph, not which functions survived linking. Unknown package sources or missing checksums stop publication.

To reproduce both files from a release checkout with Rust 1.89 and Python 3.11 or later, run the following from the repository root.

```sh
version=$(python3 -c 'import tomllib; print(tomllib.load(open("Cargo.toml","rb"))["package"]["version"])')
for arch in amd64 arm64; do
  python3 scripts/rust_sbom.py --version "$version" --arch "$arch" --output-dir target/sbom
done
```

The release attaches `rush-api-v<version>-linux-<arch>.cargo.cdx.json` for each architecture. Each Rust SBOM attestation names that platform's image manifest digest. The existing provenance and SPDX attestations name the multi-platform image index. When verifying a Rust inventory, use the matching Linux manifest from `docker buildx imagetools inspect` and compare the signed CycloneDX predicate with the downloaded JSON.

## Secret scanning

GitHub secret scanning is disabled for this repository as of December 18, 2026. Run `make security-secrets` locally to scan Git history with Gitleaks. Both `make security` and the local release command include this check. Publishing an inventory does not scan source code for secrets.
