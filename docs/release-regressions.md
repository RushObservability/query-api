# Local release checks with ClickHouse

Run `make release-integration` to check the database behavior before preparing a release. The local release script runs the same checks after `make security` and before building images or publishing refs. This includes release candidates and dry runs. A failed or missing test stops the release.

The script needs Docker, curl, Python 3 and the repository's Rust toolchain. Allow 3 GiB and three CPUs for the pinned ClickHouse container with embedded Keeper. It binds a random port on loopback, ignores inherited Rush and ClickHouse settings and creates fresh test secrets. It mounts only the read-only test configuration files. The databases are discarded on exit.

The suite checks cross-tenant reads and reader grants, notebook session and API key delegation, shared rate limits and revocation across replicas, and audit replay after a restart or a legacy chain fork. The tests run serially because they change database policies.

The last test runs with `RUSH_CLICKHOUSE_REPLICATION=true` on two more ClickHouse servers with 2 GiB each, after the first server stops. It checks that both servers get the same schema and policies, that sessions and API keys written through one server are correct on the other, and that Rush starts and writes while the second server is killed. It takes two to three minutes.

To update a test name, change the exact filter in `tests/run-release-security.sh` too.
