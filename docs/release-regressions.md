# Local release checks with ClickHouse

Run `make release-integration` to check the database behavior before preparing a release. The local release script runs the same checks after `make security` and before building images or publishing refs. This includes release candidates and dry runs. A failed or missing test stops the release.

The script needs Docker, curl, Python 3 and the repository's Rust toolchain. Allow 3 GiB and three CPUs for the pinned ClickHouse container with embedded Keeper. It binds a random port on loopback, ignores inherited Rush and ClickHouse settings and creates fresh test secrets. It mounts only the two read-only test configuration files. The database is discarded on exit.

The suite checks cross-tenant reads and reader grants, notebook session and API key delegation, shared rate limits and revocation across replicas, and audit replay after a restart or a legacy chain fork. The tests run serially because they change database policies. To update a test name, change the exact filter in `tests/run-release-security.sh` too.
