# syntax=docker/dockerfile:1.7
# Same builder and runtime as the collector images: a digest-pinned Rust
# builder and the distroless Chainguard glibc-dynamic runtime.
ARG RUST_IMAGE=rust:1.89-slim@sha256:8cffb8fe4e8a95cf0d6a2060375e5a28aff4c752155aa9f1f9193530769bdf66
ARG CHAINGUARD_RUNTIME_IMAGE=cgr.dev/chainguard/glibc-dynamic@sha256:1b4cf2ab0f4b5757fa656026cc2aec75a823fd535f22aca7dc55249ffc3ed4d2
ARG CHAINGUARD_WOLFI_IMAGE=cgr.dev/chainguard/wolfi-base@sha256:360896efb0753a5701c48f860e17130c205eae5a264797aa3e7ea126ee2923a7

FROM ${RUST_IMAGE} AS builder

# build-essential (gcc + make) is required to compile jemalloc-sys, which runs
# jemalloc's own configure + make during the build of the tikv-jemallocator dep.
RUN apt-get update && apt-get install -y pkg-config libssl-dev build-essential ca-certificates curl && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY contracts ./contracts

RUN cargo build --locked --release --no-default-features --features oss

FROM ${CHAINGUARD_RUNTIME_IMAGE} AS runtime-base

# rush-api links OpenSSL (SAML, SSO, config encryption, SMTP TLS), which
# glibc-dynamic does not ship. Install Wolfi's libssl3/libcrypto3, built for
# the same glibc, and register them in a copy of the runtime's apk database so
# Trivy and the SBOM report the OpenSSL version the image carries.
FROM ${CHAINGUARD_WOLFI_IMAGE} AS openssl
COPY --from=runtime-base /usr/lib/apk/db/installed /tmp/runtime-installed
COPY scripts/select-openssl-packages.awk /tmp/select-openssl-packages.awk
RUN apk add --no-cache libssl3 libcrypto3 \
    && awk -f /tmp/select-openssl-packages.awk /usr/lib/apk/db/installed > /tmp/openssl-installed \
    && awk 'BEGIN { RS = ""; ORS = "\n\n" } 1' /tmp/runtime-installed /tmp/openssl-installed > /tmp/installed \
    && mkdir -p /tmp/sbom \
    && for package in $(awk -F: '/^P:/ { name = $2 } /^V:/ { print name "-" $2 }' /tmp/openssl-installed); do \
         cp "/var/lib/db/sbom/${package}.spdx.json" /tmp/sbom/ || exit 1; \
       done

FROM runtime-base

COPY --from=openssl /usr/lib/libssl.so.3 /usr/lib/libcrypto.so.3 /usr/lib/
COPY --from=openssl /tmp/installed /usr/lib/apk/db/installed
COPY --from=openssl /tmp/sbom/ /var/lib/db/sbom/
COPY --from=builder /app/target/release/rush-api /usr/local/bin/rush-api
COPY --from=builder /app/target/release/rush-anomaly-engine /usr/local/bin/anomaly_engine

# Numeric IDs let Kubernetes verify runAsNonRoot without resolving a passwd
# entry, which this distroless runtime doesn't have. 999 matches the Helm
# chart's fsGroup.
USER 999:999
# The program listens on loopback by default, which published ports and
# Kubernetes probes cannot reach. `::` accepts IPv6 and IPv4 clients; the
# container network and the published ports control the exposure.
ENV RUSH_LISTEN_ADDR=::
EXPOSE 8080

CMD ["rush-api"]
