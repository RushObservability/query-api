BINARY  := rush-api
VERSION := $(shell grep '^version' Cargo.toml | head -1 | sed 's/.*"\(.*\)"/\1/')
COMMIT  := $(shell git rev-parse --short HEAD 2>/dev/null || echo "unknown")
FEATURES ?= oss
CARGO_FEATURES := --no-default-features --features $(FEATURES)
LICENSE_ROOT ?= ../query-api-license
LICENSE_FILE ?= .rush-license.jwt
LICENSE_PUBLIC_KEY_FILE ?= ../license-service/license-pub.pem
LICENSED_TARGET_DIR ?= $(abspath $(LICENSE_ROOT))/target
LICENSED_BINARY := $(LICENSED_TARGET_DIR)/debug/$(BINARY)
LICENSED_PORT ?= 8080

# Local development wiring. These values are used only by `make dev` and
# `make watch`; `make run` sources the production-style `.env` file instead.
DEV_RUSH_PORT                := 8080
DEV_CLICKHOUSE_URL           := http://localhost:8123
DEV_SRE_AGENT_URL            := http://localhost:8081
DEV_SRE_AGENT_INTERNAL_TOKEN := dev-local-agent-token
DEV_COLLECTOR_MANAGER        := false
DEV_INTEGRATION_KEY           := rush-local-integration-key-change-me
DEV_CONFIG_ENCRYPTION_KEY     := rush-local-config-encryption-key-32-bytes
DEV_API_KEY_SECRET            := rush-local-api-key-hmac-secret-change-me
DEV_ALLOW_PRIVATE_NOTIFICATION_URLS := true
DEV_ALLOWED_ORIGINS           := http://localhost:5173,http://localhost:8080
DEV_ALLOW_ANONYMOUS_DEFAULT  := true

.PHONY: build build-release release release-rc release-integration run run-anomaly dev check test fmt lint security security-scripts security-secrets security-audit security-policy clean docker package \
        up up-full down deps logs run-local watch watch-anomaly licensed-check licensed-test licensed-build licensed-dev dev-license

## Development — local binary + ClickHouse in Docker

deps:                 ## Start ClickHouse in Docker
	docker compose up -d clickhouse
	@echo "Waiting for ClickHouse..."
	@until curl -sf http://localhost:8123/ping >/dev/null 2>&1; do sleep 1; done
	@echo "ClickHouse ready on :8123"

dev: deps             ## Run the community query-api with local development wiring
	if [ -f ../.env ]; then set -a; . ../.env; set +a; fi; \
	RUSH_PORT=$(DEV_RUSH_PORT) \
	RUSH_ENVIRONMENT=development \
	RUSH_API_KEY_SECRET="$${RUSH_API_KEY_SECRET:-$(DEV_API_KEY_SECRET)}" \
	CLICKHOUSE_URL=$(DEV_CLICKHOUSE_URL) \
	SRE_AGENT_URL=$(DEV_SRE_AGENT_URL) \
	SRE_AGENT_INTERNAL_TOKEN=$(DEV_SRE_AGENT_INTERNAL_TOKEN) \
	RUSH_COLLECTOR_MANAGER_ENABLED=$(DEV_COLLECTOR_MANAGER) \
	RUSH_INTEGRATION_ENCRYPTION_KEY=$(DEV_INTEGRATION_KEY) \
	RUSH_CONFIG_ENCRYPTION_KEY="$${RUSH_CONFIG_ENCRYPTION_KEY:-$(DEV_CONFIG_ENCRYPTION_KEY)}" \
	RUSH_ALLOW_PRIVATE_NOTIFICATION_URLS=$(DEV_ALLOW_PRIVATE_NOTIFICATION_URLS) \
	RUSH_ALLOWED_ORIGINS=$(DEV_ALLOWED_ORIGINS) \
	RUSH_ALLOW_ANONYMOUS_DEFAULT=$(DEV_ALLOW_ANONYMOUS_DEFAULT) \
	RUST_LOG=rush_api=debug,tower_http=debug \
	cargo run $(CARGO_FEATURES) --bin $(BINARY)

run-local: dev        ## Backwards-compatible alias for dev

licensed-check:       ## Type-check the licensed query-api overlay
	@$(MAKE) -C "$(LICENSE_ROOT)" check QUERY_API_ROOT="$(CURDIR)"

licensed-test:        ## Run the licensed query-api test suite
	@$(MAKE) -C "$(LICENSE_ROOT)" test QUERY_API_ROOT="$(CURDIR)"

licensed-build:       ## Build the licensed query-api overlay
	@$(MAKE) -C "$(LICENSE_ROOT)" build QUERY_API_ROOT="$(CURDIR)"

licensed-dev: licensed-build ## Run the licensed query-api in the foreground with the normal dev environment
	@test -s "$(LICENSE_FILE)" || { echo "Missing $(LICENSE_FILE). Run 'make issue-dev-license' in ../license-service." >&2; exit 1; }
	@test -s "$(LICENSE_PUBLIC_KEY_FILE)" || { echo "Missing $(LICENSE_PUBLIC_KEY_FILE). Run 'make keys' in ../license-service." >&2; exit 1; }
	@if [ -f ../.env ]; then set -a; . ../.env; set +a; fi; \
	if [ -f ./.env ]; then set -a; . ./.env; set +a; fi; \
	RUSH_LICENSE_KEY="$$(tr -d '\r\n' < "$(LICENSE_FILE)")" \
	RUSH_LICENSE_PUBKEY="$$(cat "$(LICENSE_PUBLIC_KEY_FILE)")" \
	RUSH_PORT=$(LICENSED_PORT) \
	RUSH_ENVIRONMENT=development \
	RUSH_API_KEY_SECRET="$${RUSH_API_KEY_SECRET:-$(DEV_API_KEY_SECRET)}" \
	CLICKHOUSE_URL="$${CLICKHOUSE_URL:-$(DEV_CLICKHOUSE_URL)}" \
	SRE_AGENT_URL=$(DEV_SRE_AGENT_URL) \
	SRE_AGENT_INTERNAL_TOKEN=$(DEV_SRE_AGENT_INTERNAL_TOKEN) \
	RUSH_COLLECTOR_MANAGER_ENABLED=$(DEV_COLLECTOR_MANAGER) \
	RUSH_INTEGRATION_ENCRYPTION_KEY=$(DEV_INTEGRATION_KEY) \
	RUSH_CONFIG_ENCRYPTION_KEY="$${RUSH_CONFIG_ENCRYPTION_KEY:-$(DEV_CONFIG_ENCRYPTION_KEY)}" \
	RUSH_ALLOW_PRIVATE_NOTIFICATION_URLS=$(DEV_ALLOW_PRIVATE_NOTIFICATION_URLS) \
	RUSH_ALLOWED_ORIGINS=$(DEV_ALLOWED_ORIGINS) \
	RUSH_ALLOW_ANONYMOUS_DEFAULT=$(DEV_ALLOW_ANONYMOUS_DEFAULT) \
	RUST_LOG=rush_api=debug,tower_http=debug \
	"$(LICENSED_BINARY)"

dev-license: licensed-dev ## Alias for licensed-dev

build:                ## Build debug binary
	cargo build $(CARGO_FEATURES)

build-release:        ## Build optimised release binary
	cargo build --release $(CARGO_FEATURES)

run:                  ## Run query-api in debug mode (no dependency start)
	@set -e; \
	if [ -f ../.env ]; then set -a; . ../.env; set +a; fi; \
	test -f .env || { echo "ERROR: query-api/.env is required for make run" >&2; exit 1; }; \
	set -a; . ./.env; set +a; \
	RUSH_COLLECTOR_MANAGER_ENABLED="$${RUSH_COLLECTOR_MANAGER_ENABLED:-$(DEV_COLLECTOR_MANAGER)}" \
	RUSH_INTEGRATION_ENCRYPTION_KEY="$${RUSH_INTEGRATION_ENCRYPTION_KEY:-$(DEV_INTEGRATION_KEY)}" \
	RUSH_CONFIG_ENCRYPTION_KEY="$${RUSH_CONFIG_ENCRYPTION_KEY:-$(DEV_CONFIG_ENCRYPTION_KEY)}" \
	RUST_LOG="$${RUST_LOG:-rush_api=info,tower_http=info}" cargo run $(CARGO_FEATURES) --bin $(BINARY)

run-anomaly:          ## Run anomaly engine in debug mode
	RUST_LOG=rush_api=debug \
	cargo run --bin wide-anomaly-engine

watch:                 ## Watch the community query-api with local development wiring
	if [ -f ../.env ]; then set -a; . ../.env; set +a; fi; \
	RUSH_PORT=$(DEV_RUSH_PORT) \
	RUSH_ENVIRONMENT=development \
	RUSH_API_KEY_SECRET="$${RUSH_API_KEY_SECRET:-$(DEV_API_KEY_SECRET)}" \
	CLICKHOUSE_URL=$(DEV_CLICKHOUSE_URL) \
	SRE_AGENT_URL=$(DEV_SRE_AGENT_URL) \
	SRE_AGENT_INTERNAL_TOKEN=$(DEV_SRE_AGENT_INTERNAL_TOKEN) \
	RUSH_COLLECTOR_MANAGER_ENABLED=$(DEV_COLLECTOR_MANAGER) \
	RUSH_INTEGRATION_ENCRYPTION_KEY=$(DEV_INTEGRATION_KEY) \
	RUSH_CONFIG_ENCRYPTION_KEY="$${RUSH_CONFIG_ENCRYPTION_KEY:-$(DEV_CONFIG_ENCRYPTION_KEY)}" \
	RUSH_ALLOW_PRIVATE_NOTIFICATION_URLS=$(DEV_ALLOW_PRIVATE_NOTIFICATION_URLS) \
	RUSH_ALLOWED_ORIGINS=$(DEV_ALLOWED_ORIGINS) \
	RUSH_ALLOW_ANONYMOUS_DEFAULT=$(DEV_ALLOW_ANONYMOUS_DEFAULT) \
	RUST_LOG=rush_api=debug,tower_http=debug \
	cargo watch -x 'run $(CARGO_FEATURES) --bin $(BINARY)'

watch-anomaly:        ## Watch & restart anomaly engine on code changes
	RUST_LOG=rush_api=debug \
	cargo watch -x 'run --bin wide-anomaly-engine'

## Quality

check:                ## Type-check without building
	cargo check $(CARGO_FEATURES)

test:                 ## Run tests
	cargo test $(CARGO_FEATURES)

fmt:                  ## Format code
	cargo fmt

lint:                 ## Run clippy lints
	cargo clippy --all-targets --all-features -- -D clippy::correctness -D clippy::suspicious

security: security-scripts security-secrets security-audit security-policy ## Run the release security gate without releasing

security-scripts:     ## Release workflow script tests and security policy checks (needs ripgrep)
	@# The policy scripts report "passed" when rg is missing, so require it up front.
	@command -v rg >/dev/null 2>&1 || { echo "ripgrep (rg) is required for the security policy checks: brew install ripgrep" >&2; exit 1; }
	python3 scripts/test-licensed-dispatch.py
	python3 scripts/test-release-version.py
	python3 scripts/test-openssl-packages.py
	python3 scripts/test-rust-sbom.py
	bash scripts/check-container-policy.sh
	bash scripts/check-public-errors.sh
	bash scripts/check-llm-gateway.sh
	bash scripts/check-security-regressions.sh

security-secrets:     ## Scan Git history for committed secrets
	@command -v gitleaks >/dev/null 2>&1 || { echo "Install Gitleaks to scan the release history." >&2; exit 1; }
	gitleaks git --log-opts='--full-history --diff-merges=first-parent HEAD' --redact=100 --no-banner .

security-audit:       ## Scan Cargo.lock against RustSec (reviewed exceptions in .cargo/audit.toml)
	cargo audit

security-policy:      ## Enforce deny.toml advisory, license, source, and dependency policy
	cargo deny check --hide-inclusion-graph advisories bans licenses sources

## Release

release-integration:  ## Run the release regressions against disposable ClickHouse and Keeper
	bash tests/run-release-security.sh

release:              ## Open a version-bump PR; VERSION=x.y.z overrides the automatic patch bump
	@VERSION="$(if $(filter command line,$(origin VERSION)),$(VERSION),)" DRY_RUN="$(DRY_RUN)" ./scripts/release.sh

release-rc:           ## Build and push a release-candidate image + tag (next patch -rc.N, no PR); VERSION=x.y.z sets the base, PLATFORMS overrides linux/amd64,linux/arm64
	@VERSION="$(if $(filter command line,$(origin VERSION)),$(VERSION),)" DRY_RUN="$(DRY_RUN)" PLATFORMS="$(PLATFORMS)" RC=1 ./scripts/release.sh

## Docker Compose

up:                   ## Start ClickHouse only (for local dev)
	docker compose up -d clickhouse

up-full:              ## Start everything in Docker (ClickHouse + query-api)
	docker compose --profile full up -d --build

down:                 ## Stop all Docker services
	docker compose --profile full down

logs:                 ## Tail Docker compose logs
	docker compose --profile full logs -f

## Docker (standalone)

docker:               ## Build Docker image
	docker build -t $(BINARY):$(VERSION) -t $(BINARY):latest .

docker-run:           ## Run via Docker (connects to host ClickHouse)
	docker run --rm -p 8080:8080 \
		-e CLICKHOUSE_URL=http://host.docker.internal:8123 \
		$(BINARY):latest

## Package

package: build-release ## Package release binary into tarball
	@mkdir -p dist
	cp target/release/$(BINARY) dist/
	cd dist && tar czf $(BINARY)-$(VERSION)-$(COMMIT).tar.gz $(BINARY)
	@rm dist/$(BINARY)
	@echo "Packaged: dist/$(BINARY)-$(VERSION)-$(COMMIT).tar.gz"

## Cleanup

clean:                ## Remove build artefacts
	cargo clean
	rm -rf dist

clean-all: clean down ## Remove build artefacts + Docker volumes
	docker compose --profile full down -v

## Help

help:                 ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

.DEFAULT_GOAL := help
