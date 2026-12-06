# Endpoint child recovery diagnosis — December 6, 2026

## Diagnosis

The closed Windows trial establishes a live failure, not successful child recovery: action `child-restart` exited 1, and automatic contained-child replacement/readiness restoration remain open. The accepted master and both workers ran `1a5b7591`; the local watchdog correction in `80e3b973` was not deployed. The failure is therefore consistent with a deployment-version mismatch. The durable summary does not retain enough action output to diagnose a separate harness defect, so none is asserted.

The pre-correction connection watchdog called `Runtime::stop()` whenever health was false. For an approved endpoint, the runtime's periodic probe owns the `StartupSupervisor::ensure_ready` recovery loop. `stop()` resets endpoint readiness and aborts that monitor task. A transient unhealthy interval while the supervisor replaces a crashed child could therefore cancel the recovery loop before it restored readiness.

The current branch already contains the targeted correction at commit `80e3b973c4ef10ea95f623a4ce6adcc05b06eda3`: the watchdog routes through `Runtime::monitor_health()`, which stops ordinary unhealthy runtimes but preserves an endpoint-loaded runtime and its supervisor while recovery is in progress. The same commit adds a deterministic local regression that kills the supervised child, blocks its replacement probe, invokes the watchdog, releases readiness, and verifies the replacement identity and recovered model. Current `HEAD` is `1f5fe4dfeec00fb822fef179b1db4f4ff7b3f261` and includes that correction.

No additional Rust source defect was found for this failure, so this task makes no new code or test change. This is a live retest requirement against a worker built from the corrected source, with per-component version provenance recorded. The existing failed trial remains failed until that retest passes.

## Commands and results

- `cargo test --locked worker::endpoint_startup::tests::recovery::connection_watchdog_preserves_idle_endpoint_recovery -- --exact` — selected zero tests because the fully qualified test path did not match the test binary's name filter; not counted as validation.
- `cargo test --locked connection_watchdog_preserves_idle_endpoint_recovery -- --nocapture` (from `rust/app`) — passed, 1 test.
- `cargo test --locked worker::runtime::endpoint_startup::tests::recovery -- --nocapture` (from `rust/app`) — passed, 4 tests; 0 failed.
- `git show 1a5b7591..80e3b973 -- rust/app/src/worker/connection.rs rust/app/src/worker/runtime.rs rust/app/src/worker/endpoint_startup.rs` — confirms the watchdog preservation change and its recovery regression are the relevant source delta.

No other Cargo process was run concurrently. No deployment, cloud, provider, or video operation was performed.

## Remaining live verification

Deploy the corrected worker build to the authorized Windows trial environment and repeat the supervised endpoint-child crash scenario. Verify that the child is replaced under the same worker session, exact model readiness returns, routing succeeds afterward, and only one approved child remains owned. Record the actual worker binary/source version and retain the action/check receipts. The prior run's manual recovery and native-worker restart do not satisfy this gate.
