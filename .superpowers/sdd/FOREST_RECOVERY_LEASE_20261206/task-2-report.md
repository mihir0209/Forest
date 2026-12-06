# Task 2 — recover idle worker runtime in the connected session

Status: implementation and review follow-up complete; independent re-review remains open.

## Source and scope

- Repository: `/devspace/Projects/Forest`, branch `codex/forest-cluster`.
- Base: `1cf47334133aa5d8093bbfa6505a5f3a7471ac3b` (Task 1 durable lease commit).
- Original Task 2 tested Linux full-suite tree: `2a5e3671972cda9f17bda8d45149948a9eb6a032`. The Windows GNU compile tree: `ea4e951a4e54a7fd82e4fa2b542cde74481a9b0a`. The only source difference between those earlier trees is `#[cfg(unix)]` on a test-fixture-only `WorkerConfig` field; the production runtime code is identical. This review follow-up adds only an integration regression and documentation; neither the full suite nor Windows cross-compilation was rerun on the follow-up tree.
- Changes are confined to `rust/app/src/worker/connection.rs`, its new `connection_idle_tests.rs`, and the existing TLS test helper visibility. This change does not alter Task 1's mandatory `lease_expires_at` fencing.
- No cloud/provider requests, Azure operations, deployments, credential inspection, external video generation, UI/mobile changes, push, merge, or release were performed for this task.

## Behavior delivered

`registered_session` now tracks idle runtime preparation with a monotonic, bounded backoff starting at one second and capped at 30 seconds. Failed probes and observed loss of idle runtime health schedule another preparation attempt without reconnecting. Successful preparation resets the retry delay. Preparation starts only after reconciliation, with a selected active model and valid disk/GPU telemetry, while no job or signed operation owns the runtime, and before shutdown. Readiness stays false until the exact active model and version prepare successfully. The existing connection select loop continues to process heartbeats and lease-control messages while preparation runs.

Preparation remains exclusive: a signed operation cancels an in-progress idle warmup and takes the returned runtime after it stops. Idle retries do not preempt an operation, job, or waiting job. Empty/drained model inventory, invalid resources, and pre-reconciliation state remain cold.

## Behavioral tests and TDD evidence

The loopback test fixture uses a real TLS WebSocket worker session, local HTTP model endpoint, filesystem-backed worker config and SQLite journal. It exercises the actual session loop and exact reported model identity.

| Phase | Evidence |
|---|---|
| RED | `task-2-red-idle-final.log`: 5 tests; 2 passed and 3 failed. Two failures captured the intended initial-probe-no-retry and invalid-resource-gate regressions. The third was a mistaken assertion about an initialized inventory with no selected model; it was corrected and is not claimed as valid RED evidence. SHA-256 `1ad9a5e4769f3e372a49c77c0729706dcbce0e84280ab7fbbbcee9b16fdc19d2`. |
| GREEN | `task-2-green-idle-fixed.log`: 6 passed, 0 failed, 0 ignored. Covers same-session initial probe-failure recovery and exact model identity, retry intervals/cap/reset, reconciliation/resource/model/drain gates, shutdown cancellation, and signed-operation cancellation and ownership. SHA-256 `c292f3ece2d92df7e00907cd372c078ddb7917ae6c4a989bfb736339c9bdfa66`. |
| Health-loss review follow-up | `task-2-green-health-loss.log`: the additional same-session runtime-health-loss recovery regression passed 1/1. It establishes initial readiness, degrades the local HTTP model endpoint, observes an unhealthy heartbeat with no loaded models on the existing WSS session, restores endpoint readiness, then checks exact model id/version on the healthy heartbeat. SHA-256 `9835defa621926204ad92e120246366c49198287351390675ee49e2b31b3451b`. The complete focused idle module passed 7/7 after adding this case. |
| Full locked suite | Fresh PostgreSQL-backed run on the pre-review-follow-up tree: 677 passed, 0 failed, 0 ignored across all Rust harnesses. This full-suite result predates the additional test-only health-loss regression; the suite was not rerun for that test-only addition. Log SHA-256 `f5421cdc276cabc968bd27e80a626743af6c6fd09ac27b13c2a99c9b3de10b58`. PostgreSQL 18.6 ran on loopback port 42819 with explicit `sslmode=disable`; the fixture stopped and its temporary directory was removed at `2026-12-06T13:18:35Z`. Receipt: `task-2-full-fixture-receipt.txt`. |
| Windows compile check | `cargo test --locked --target x86_64-pc-windows-gnu --no-run`: exit 0; all 16 test executables compiled. Log SHA-256 `eab41c70a60a35ef0e184f43a502f67559fcec9ac04b32cbbabd70d5cc6768f4`. This is cross-compilation, not Windows execution. |

The original RED and six-case GREEN output files identify `worker::connection::idle_tests` and their outcomes, but do not embed shell arguments; shell history for those invocations is unavailable. Their exact historical command lines therefore cannot be independently verified. The equivalent focused filter is `cargo test --locked --lib worker::connection::idle_tests -- --nocapture` from `rust/app`; this is a replay command, not a claim about the historical shell invocation. The new review regression was run with `cargo test --locked --manifest-path rust/app/Cargo.toml --lib worker::connection::idle_tests::native_wss_idle_runtime_health_loss_recovers_without_reconnect -- --exact --nocapture`, followed by `cargo test --locked --manifest-path rust/app/Cargo.toml --lib worker::connection::idle_tests -- --nocapture` (7 passed). No database URL is needed for these loopback-only unit tests.

The full-suite Cargo arguments are recorded in the task handoff as `cargo test --locked -- --test-threads=2` from `rust/app`. The fixture URL is exactly `postgresql://forest_fixture@127.0.0.1:42819/forest_task2?sslmode=disable`, as retained in `task-2-full-fixture.env`. The full-suite log does not record whether the URL reached the process by sourcing that export file or by an inline assignment, so the exact historical shell line cannot be independently reconstructed. Together, the handoff, suite log, and fixture receipt establish the Cargo arguments and `TEST_DATABASE_URL` value, but not the shell's environment-passing syntax.

Test authoring had two corrected intermediate failures: `task-2-green-idle.log` contained an overly strict probe-call-count assertion, and `task-2-green-idle-retry.log` failed to compile because the test omitted its `AtomicUsize` import. The assertion was narrowed to the behavior under test and the import was added before the passing focused and full runs. The initial Windows compile also exposed one test-only dead-code warning for a Unix-only fixture field; the field was cfg-gated and the successful final Windows compile has no warning from this change. It retains nine unrelated warnings: unused imports/variables or a dead test helper in `cli/service.rs`, `cli/daemon.rs`, `connection_writer_tests.rs`, `endpoint_startup.rs`, and `lifecycle_fs.rs`. The full-suite output contains synthetic negative-path diagnostics; the raw log is retained. They were not presented as additional failures.

## Limitations

No Windows runtime, Task Scheduler, DPAPI, GPU, real GGUF inference, ComfyUI, office CGNAT, or production deployment result is established by these local tests. The closed Windows trial remains the source of live evidence. The acceptance note in `deploy/recovery-lease-validation-2026-12-06.md` preserves its failures and resource cleanup state. The Task 2 change has not been deployed to the trial workers.
