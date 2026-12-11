# Build and verify Forest

The production server and worker are the Rust workspace at `rust/app/`. The dashboard source is the repository's `src/` and `public/`, including `src/app/cluster/`. `rust/app/ui/` is generated embedded output, not the place to edit pages. Production does not run the old Node server alongside Rust.

Read [AGENTS.md](../AGENTS.md) before changes. For frontend changes, read the guide matching the installed Next.js version under `node_modules/next/dist/docs/`; do not assume an older routing/build API. Preserve compatibility provider routes and test their behavior when changing cluster interception.

## Prerequisites

Use a current stable Rust toolchain with Edition 2024 support and your platform's native C/linker tools for bundled SQLite and crypto dependencies. Native Windows release builds use MSVC and its supported build tools. A successful Linux build/cross-check does not establish Windows runtime behavior.

Dashboard builds use Node.js 22 in the Docker/release recipes. `package.json` declares its minimum; use a version supported by the resolved Next.js dependencies. Some development scripts use recent Node APIs such as `util.parseEnv`. Install frontend dependencies before rebuilding:

```sh
npm install --no-audit --no-fund --package-lock=false
```

The repository does not track a root npm lockfile, so this command resolves the permitted ranges. Do not describe that as a fully frozen dependency build. Cargo does have a lockfile; use `--locked`.

## Rust iteration and embedded dashboard

```sh
cargo check --locked --manifest-path rust/app/Cargo.toml
cargo build --locked --manifest-path rust/app/Cargo.toml --bin 9r
```

To build the complete release with fresh UI from the repository root:

```sh
./build.sh --rebuild-ui
node scripts/verify-embedded-ui.mjs
```

The native release binary is `rust/app/target/release/9r` (`9r.exe` on Windows native builds). The build script is Bash; the Windows release workflow provides the native MSVC packaging path. Generated assets are deliberately ignored in Git and must be recreated before distributing a full dashboard binary. A Rust-only rebuild can embed stale assets if you previously built the frontend and then edited it.

For a visual preview with sample cluster records, start the local master and sign in, then open `/cluster?demo=1` on its loopback URL. The sample mode stays active across cluster tabs in that browser tab and blocks cluster mutations. Use `/cluster?demo=0` to return to live data. It never writes sample workers, models, jobs, or users to PostgreSQL.

The root [Dockerfile](../Dockerfile) builds the frontend and static Linux Rust binary in separate stages and packages a nonroot distroless image. See [Docker](../DOCKER.md). The native release matrix and signed Windows release files are described in [the script reference](scripts-and-cli.md).

## Low-memory builds

Invoke bare `cargo` so the host's configured wrapper/cache/linker can take effect. On the shared development host, the memory coordinator may queue builds; wait for the existing build rather than killing it or bypassing the gate. Run one Cargo invocation at a time per agent. Prefer `cargo check --locked` for iteration.

Do not set `RUSTFLAGS` in the environment, force parallel Cargo builds, or set `CARGO_HOST_GATE_BYPASS=1`. Put any justified project flags in Cargo configuration after checking the host's existing linker choices. Limit concurrency on smaller hosts through their normal Cargo settings. Slow cold C/Rust builds are expected under memory limits; repeat builds can reuse caches. These host tools are not runtime prerequisites for Forest users. [Rust development details](../deploy/rust-development.md) records the profile and host constraints.

## Run tests with a disposable database

Some PostgreSQL-dependent tests return early when `TEST_DATABASE_URL` is absent. A passing command without that variable is not evidence that the database integration paths ran. Tests may create/drop schemas/databases, so never point them at a real master, preview, or shared project database, and do not export production `DATABASE_URL` into the test shell.

Create a dedicated local fixture only when you intend to run the integration suite. The following example publishes PostgreSQL on loopback only, uses a clearly test-only password, and deliberately has no persistent production volume:

```sh
docker run -d --name forest-dev-test-pg \
  -e POSTGRES_USER=forest \
  -e POSTGRES_PASSWORD=local-test-only-password \
  -e POSTGRES_DB=forest_test \
  -p 127.0.0.1:55439:5432 \
  postgres:17-alpine
docker exec forest-dev-test-pg pg_isready -U forest -d forest_test
```

Wait until `pg_isready` succeeds before running the next command. Choose another unused container name/port if these belong to an active task; do not delete a preexisting fixture. Construct its private connection URL using the user, password, loopback port and database you chose. Replace the placeholder below and scope it to one invocation:

```sh
TEST_DATABASE_URL='<disposable-loopback-PostgreSQL-URL>' cargo test --locked --manifest-path rust/app/Cargo.toml
```

For iteration, named integration targets include `forest_foundations`, `forest_master`, `forest_worker`, `forest_lifecycle`, `forest_scheduler`, `forest_security`, `forest_openai`, `forest_gateway`, `forest_dashboard`, `forest_runtime_recovery`, and transport/scheduler variants. For example, append `--test forest_worker` to the same command. Broaden verification when the change affects other paths; do not replace the required full gate with an unrelated benchmark.

After completing your own checks, remove only the dedicated fixture you created:

```sh
docker rm -f forest-dev-test-pg
```

The older `tests/helpers/pg.sh` also manages a disposable Docker database but replaces its configured container name and publishes its chosen port without an explicit loopback bind. Review/adapt its isolation before use. The `tests/` JavaScript suites include legacy gateway coverage and are separate from `rust/app/tests/`.

## Browser and target-machine acceptance

After a fresh UI/debug Rust build, `scripts/verify-cluster-browser.mjs` runs browser acceptance against its own temporary database. It needs `pg`, `playwright-core`, an installed compatible Chrome/Chromium binary, and a loopback test database with database-creation permission. Set `TEST_DATABASE_URL`, `CHROME_PATH` and, if needed, `BROWSER_RUST_BINARY`/`BROWSER_EVIDENCE_DIR` for the intended isolated run. Read the script first: it creates temporary accounts, signed models, explicit worker/media/Telegram fixtures, logs and a disposable database.

That suite checks browser/server behavior. Fixtures are testing dependencies and do not represent real GPUs, live Telegram delivery, production object storage or an actual Windows scheduled task. A local real master starts empty and does not populate demo models or workers.

For deployed acceptance use the actual standard account, approved runtime and target hardware. Verify enrollment, logged-out reboot, DPAPI, process-tree crash cleanup, reconnect, model download hashes/custom paths, direct peer sync, each enabled inference modality and media delivery. An HTTP provider test proves the endpoint path, not local CUDA offload. See [documentation/acceptance status](documentation-status.md) and [deployment runbooks](../deploy/README.md).
