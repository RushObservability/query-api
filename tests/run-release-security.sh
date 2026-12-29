#!/usr/bin/env bash
# This suite changes users, grants and row policies. Always use a fresh server.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
root="$(pwd -P)"
while IFS= read -r name; do
  case "$name" in
    RUSH_*|CLICKHOUSE_*|SRE_AGENT_*|RUST_TEST_NOCAPTURE|RUST_TEST_SHUFFLE|RUST_TEST_SHUFFLE_SEED) unset "$name" ;;
  esac
done < <(compgen -e)
# 26.10.4.207. Bind only an ephemeral loopback port and mount no database volumes.
image=clickhouse/clickhouse-server@sha256:4f491abc44d9f4a1747c033c35ddd5bc385521305d85ca8251ba0824ff597035
container="$(docker run --rm -d --memory=3g --cpus=3 -p 127.0.0.1::8123 \
  -e CLICKHOUSE_SKIP_USER_SETUP=1 \
  --mount "type=bind,source=$root/tests/fixtures/frontend-clickhouse.xml,target=/etc/clickhouse-server/config.d/test.xml,readonly" \
  --mount "type=bind,source=$root/tests/fixtures/clickhouse-keeper.xml,target=/etc/clickhouse-server/config.d/keeper.xml,readonly" \
  "$image")"
replicas=()
network=""
cleanup() {
  if [[ -n "${results:-}" ]]; then rm -f "$results"; fi
  docker stop --time 3 "$container" >/dev/null 2>&1 || true
  if (( ${#replicas[@]} )); then docker rm -fv "${replicas[@]}" >/dev/null 2>&1 || true; fi
  if [[ -n "$network" ]]; then docker network rm "$network" >/dev/null 2>&1 || true; fi
}
results=""
trap cleanup EXIT
address="$(docker port "$container" 8123/tcp)"
[[ "$address" =~ ^127\.0\.0\.1:[0-9]+$ ]] || { echo "Expected a local ClickHouse fixture" >&2; exit 1; }
export RUSH_TEST_CLICKHOUSE_URL="http://$address"
wait_for_clickhouse() {
  for attempt in {1..60}; do
    if curl --noproxy '*' -fs --max-time 2 "$1/ping" >/dev/null; then return; fi
    sleep 1
  done
  curl --noproxy '*' -fsS --max-time 2 "$1/ping" >/dev/null
}
wait_for_clickhouse "$RUSH_TEST_CLICKHOUSE_URL"
export RUSH_ENVIRONMENT=test RUSH_QUERY_API_REPLICAS=2 RUSH_SSO_REPLAY_STORE=keeper
for name in RUSH_API_KEY_SECRET RUSH_SESSION_HMAC_SECRET RUSH_AUDIT_HMAC_SECRET \
            RUSH_CONFIG_ENCRYPTION_KEY RUSH_SSO_TRANSACTION_SECRET SRE_AGENT_INTERNAL_TOKEN; do
  secret="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
  export "$name=$secret"
done
unset secret

# Cargo normally succeeds when an exact filter no longer matches. Check each
# selected test so a rename or removal cannot silently disable the gate.
cases=(
  audit::tests::audit_migration_concurrency_and_restart_recovery
  audit::tests::forked_legacy_outbox_rows_move_to_the_writer_chain
  notebook_delegation::integration_tests::delegated_access_rechecks_sessions_roles_keys_and_private_ownership
  notebook_delegation::integration_tests::delegated_session_acts_in_the_request_tenant
  fresh_reader_blocks_cross_tenant_queries
  reader_grants_cover_direct_nested_and_inactive_roles
  case_insensitive_name_reservation_has_one_winner_and_survives_delete
  subsequent_reads_observe_revocation_without_waiting_for_a_ttl
  rate_budget_survives_concurrency_restarts_and_store_failure
)
results="$(mktemp)"
cargo test --locked --all-features --lib --test tenant_row_policy --test tenant_policy_replicas \
  --test ingest_rate_replicas -- --ignored --test-threads=1 --exact --format pretty --color never "${cases[@]}" | tee "$results"
require_passed() {
  for test in "$@"; do
    grep -Fxq "test $test ... ok" "$results" || { echo "Missing successful release regression: $test" >&2; exit 1; }
  done
}
require_passed "${cases[@]}"

# RUSH_CLICKHOUSE_REPLICATION: two servers, one Keeper. The test kills and
# starts the second server, so its host port must stay the same.
docker stop --time 3 "$container" >/dev/null
network="$(docker network create "rush-replicas-$$")"
port="$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')"
for number in 1 2; do
  options=(-p 127.0.0.1::8123)
  if [[ "$number" == 2 ]]; then options=(-p "127.0.0.1:$port:8123"); fi
  replicas+=("$(docker run -d --memory=2g --cpus=2 "${options[@]}" \
    --network "$network" --hostname "replica-$number" --network-alias "replica-$number" \
    -e CLICKHOUSE_SKIP_USER_SETUP=1 -e "RUSH_TEST_REPLICA=replica-$number" \
    --mount "type=bind,source=$root/tests/fixtures/frontend-clickhouse.xml,target=/etc/clickhouse-server/config.d/test.xml,readonly" \
    --mount "type=bind,source=$root/tests/fixtures/clickhouse-keeper.xml,target=/etc/clickhouse-server/config.d/keeper.xml,readonly" \
    --mount "type=bind,source=$root/tests/fixtures/replicated-clickhouse.xml,target=/etc/clickhouse-server/config.d/replicated.xml,readonly" \
    "$image")")
done
export RUSH_TEST_CLICKHOUSE_URL="http://$(docker port "${replicas[0]}" 8123/tcp)"
export RUSH_TEST_CLICKHOUSE_URL_2="http://127.0.0.1:$port"
export RUSH_TEST_CLICKHOUSE_CONTAINER_2="${replicas[1]}"
wait_for_clickhouse "$RUSH_TEST_CLICKHOUSE_URL"
wait_for_clickhouse "$RUSH_TEST_CLICKHOUSE_URL_2"
replicated=rush_works_on_two_replicas_and_survives_the_loss_of_one
RUSH_CLICKHOUSE_REPLICATION=true cargo test --locked --all-features --test replicated_tables \
  -- --ignored --exact --format pretty --color never "$replicated" | tee "$results"
require_passed "$replicated"
