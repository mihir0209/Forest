# Forest Rust development builds

Run Cargo against the standalone workspace at `rust/app/Cargo.toml`. Keep artifacts
in its existing `target` directory on the repository filesystem; do not move a
large build into `/tmp` or clean another task's active artifacts.

```sh
cargo check --locked --manifest-path rust/app/Cargo.toml
cargo build --locked --manifest-path rust/app/Cargo.toml --bin 9r
TEST_DATABASE_URL='postgres://forest@127.0.0.1:55439/postgres?sslmode=disable' cargo test --locked --manifest-path rust/app/Cargo.toml
```

The test command assumes the disposable Forest PostgreSQL fixture is listening
on port 55439. Set `TEST_DATABASE_URL` for that command only. Do not set
`DATABASE_URL` globally or point tests at a shared database. The default parallel
command passed 551 tests with no failures or ignored tests on 2026-12-05. Library
translator/admin-token tests use scoped task-local values with automatic
restoration and unchanged production environment reads. New spawned tasks do
not inherit those test scopes; establish a scope explicitly when delegating an
environment-dependent reader. Dashboard fixtures coordinate their process-wide
token ownership through Drop. Security tests retain separate named cases and
hold their shared environment lock until their individual runtime and background
tasks have stopped; nested environment guards restore prior values. These are
per-process fixture locks, not a global serial-test command.
The existing `--test forest_worker`, `--test forest_gateway`, and other named
integration targets remain available; they retain their separate process state.

The dev and test profiles keep application line tables and suppress dependency
debug information. Release size settings are unchanged. The `9r` entry point uses
the `ninerouter` library rather than compiling the application modules again;
their unit tests run once in the library. The binary test target has no unique
unit tests. Integration tests continue exercising the library and native binary.

Tokio explicitly enables filesystem, buffered/asynchronous I/O, macros,
networking, child processes, the multithread runtime, signals, synchronization,
and timers. Async standard I/O is unused and is excluded. Hyper retains client,
server, HTTP/1 and HTTP/2 support; its feature union is equivalent to `full` in
the currently resolved version. Features may also be enabled transitively: use
`cargo tree --locked --manifest-path rust/app/Cargo.toml -e features -i tokio` (or `hyper`)
to inspect the resolved graph before removing more features.

On the handoff host, `~/.cargo/config.toml` already limits builds to two jobs,
uses sccache, and selects mold 3.0.0 with two linker threads on Linux x86_64.
The host's `cargo` wrapper queues concurrent builds and adaptively reduces
parallelism to one job under memory pressure or overlapping builds. Invoke bare
`cargo` and let that gate select one or two jobs; do not bypass it, override
`RUSTFLAGS`, force `-j 2`, or start multiple Cargo commands in parallel. Queueing
and slower cold builds are expected. Prefer `cargo check --locked` for iteration.
On other hosts, bound build concurrency to at most two jobs through local Cargo
configuration; the command above uses the standard test runner's parallelism.
Those tools and the global split-debug/allocator settings belong to that host;
they are not prerequisites committed by Forest. The repository does not override
target rustflags or split-debuginfo, preserving other hosts' linker choices and
Windows MSVC compatibility. Windows builds still require native verification.

`cargo-llvm-lines` and `cargo-nextest` were present on the handoff host;
`cargo-clif`, `cargo-wild`, and `with-jemalloc-lowmem` were not on PATH. The
standard Cargo commands above support this workflow. Before a broader
domain/DB/routes crate extraction, collect a matching current LLVM-lines and
timing/RSS baseline, then measure the bounded candidate with identical settings.
The database adapters share types and migrations with cluster code, while routes
compose their shared application state; a broad extraction needs a separate
design and review. A single current build/test timing is not evidence of a
speedup. Maximum RSS from `/usr/bin/time -v` covers the timed command and its
accounted descendants, not aggregate concurrent process memory; an existing
detached sccache server may also keep compiler memory outside that accounting.

## Dependency maintenance and native launcher checks

Task9A upgrades bundled SQLite to 3.54.1 through rusqlite 0.41.1/libsqlite3-sys 0.39.1,
URL to 2.5.9 and the yanked pin-project-lite pin to non-yanked 0.2.19. The rusqlite
crate declares Rust 1.89 as its minimum. Local dev/test and release-mode checks
passed with rustc 1.99.1; older compiler and Windows execution remain unverified.
Existing database migrations, WAL journals and restart tests pass with the new
bundle. Chrono 0.4.45 remains explicit maintenance debt under
RUSTSEC-2026-0543 (unmaintained; no patched version). Migrating persisted/protocol
timestamp formats and clock handling needs a separate compatibility change.
Re-scan the final lockfile after subsequent integration slices.

Run the launcher regression with `node --test tests/native-launcher.test.mjs`.
Unix SIGINT/SIGTERM received by the Node launcher are forwarded once to 9r, and
the launcher waits for child close before returning its status. The Linux
real-server check requires an existing release binary; it verifies health 200,
signals only the Node PID, then checks the native PID and listener are gone.
Windows handled termination uses `taskkill.exe /PID <nativePID> /T /F` and waits
for both taskkill and the child. Windows does not provide interceptable POSIX
signals through Node's process-kill API: external automation must stop the whole
wrapper tree with `taskkill.exe /PID <launcherPID> /T /F`, rather than force-kill
only the wrapper. Windows tree/console behavior has not been executed here.
SIGKILL also bypasses Unix forwarding. Docker and systemd continue supervising
the native binary directly with their existing process-tree boundaries.

Master outbound queues remain bounded at 64 frames. Full/closed queue diagnostics
identify the session and fixed failure reason without logging frame payloads.
The failed matching transport disconnects and stops draining queued frames;
attempts and resource leases remain durable until acknowledged cleanup or safe
expiry. Reconnect does not reuse capacity held by an unexpired lease, and an
expired attempt still needs fresh runtime-health evidence before rescheduling.
