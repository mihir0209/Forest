# Task 2 — endpoint supervision and bounded startup evidence

Status: DONE_WITH_CONCERNS for independent review and the controller's final
Linux/Windows build and actual Windows acceptance gates.

## Scope and source

- Branch: `codex/forest-cluster`; baseline:
  `64d0771abedce8b5d272735bf1aa0b5f792f265d`.
- Continued the original implementer's uncommitted Task 2 changes without
  rebuilding the implementation. No subagents, UI edits, cloud, SSH, or secret
  access occurred during finalization. The user specification and unrelated
  untracked work remain untouched.
- All Cargo runs were bare, sequential, and `--locked`; no RUSTFLAGS, forced job
  count, or host gate bypass. Full suite and final platform builds remain
  controller owned.

## Delivered files and behavior

- `rust/app/src/worker/endpoint_config.rs`: optional default-disabled startup
  attachment, fixed executable/hash/arguments/cwd/environment, portable string
  metadata, allowlisted environment, and digest binding. Omitted attachments
  preserve existing approved API-only digests.
- `rust/app/src/worker/endpoint_startup.rs`: target executable SHA-256 validation
  on a bounded blocking task, environment clearing, existing native process-tree
  containment, one owned child, readiness independent of spawn, and restart
  delay from 250 ms capped at 30 seconds. Output is discarded to protect secrets.
- `rust/app/src/worker/config.rs`: unique startup owner IDs and the generated
  PowerShell logger. The active log and single archive each have a 16 MiB bound;
  an oversized legacy active file retains only its bounded tail. Worker output
  becomes a redacted marker. The wrapper records actual child exit status and
  retains the 60-second retry. Finalization scoped native execution to
  `ErrorActionPreference=Continue` so Windows PowerShell 5.1 native stderr does
  not terminate the wrapper, restoring `Stop` afterward.
- `rust/app/src/worker/mod.rs`: creates the generated private `start-worker.ps1`
  alongside `start-worker.cmd` during new worker enrollment.
- `rust/app/src/worker/runtime.rs` and `connection.rs`: startup ownership persists
  across ordinary reconnects, health monitoring reprobes/restarts the owned
  service, and final shutdown closes services. The existing Runtime Drop now
  also aborts health monitors so detached tasks cannot retain supervisor owners.
- `rust/app/src/worker/openai_tls_tests.rs`: API-only fixture uses `startup: None`.
- `rust/app/tests/forest_runtime_recovery.rs`: job and individual attempt event
  lists must be nonempty before contiguous sequence assertions. Expired active
  fleet leases are queried from PostgreSQL, asserted zero, and the measured
  count is printed instead of a literal zero. The individual-attempt nonempty
  assertion was added during finalization after the inherited fleet run.
- `rust/app/src/worker/openai_multimodal.rs`: Task 1 minor T1M1 carry-forward,
  explicitly rejects special-use IPv4 `192.88.99.0/24` and adds its regression.
- `docs/worker-endpoint-startup.md` and
  `deploy/worker-openai-compatible.md`: profile shape, native digest command,
  protected credentials and fixed local approval, ownership, runtime limits,
  Windows upgrade and standard-account task checks, and pending native checks.

## Fresh finalizer verification

1. `cargo test --locked --manifest-path rust/app/Cargo.toml --lib startup`
   after the inherited archive-tail and merged Drop edits: **7 passed, 0 failed**,
   505 filtered, 1.38 seconds of test execution.
2. The identical command after the PowerShell stderr preference correction:
   **7 passed, 0 failed**, 505 filtered, 1.37 seconds of test execution, compilation
   14.72 seconds. This is the final focused source receipt.

The seven include the generated-wrapper source check, duplicate startup owner
rejection, exact executable mismatch, real Unix child reuse/crash/replacement
and descendant cleanup, live-child/unavailable-model-probe rejection, and two
existing startup tests selected by the filter. The real child fixture kills its
first child, observes a different replacement PID, terminates the supervisor,
then verifies its descendant cannot create the delayed escape marker. The probe
fixture observes the service still alive while readiness fails, then shuts down.
The generated PowerShell was not executed on Linux; `pwsh` is unavailable.

## Inherited implementer evidence

These are handoff receipts, not finalizer executions:

- `cargo test --locked --manifest-path rust/app/Cargo.toml --lib startup`:
  7/7 passed before the last archive-tail/Drop finalization.
- Profile-digest and IP-classifier focused tests: 1/1 each reported passed;
  exact original filter commands were not present in the handoff, so no command
  is reconstructed here.
- `TEST_DATABASE_URL=postgres://forest@127.0.0.1:55439/postgres?sslmode=disable cargo test --locked --manifest-path rust/app/Cargo.toml --test forest_runtime_recovery actual_master_three_native_workers_six_jobs_channel_loss_and_inflight_restart -- --nocapture`:
  1/1 passed against the approved disposable fixture, actual expired leases 0,
  no excess attempts. This preceded the extra per-attempt nonempty assertion.

## Self-review and concerns for controller gates

- Reviewed the startup attachment/digest boundary, unique local owner, retained
  runtime across reconnect, process cleanup, environment clearing, separate
  protected credentials, and redacted log bounds. Existing EXECUTE_COMMAND
  journal/dedup/unknown-side-effect paths are unchanged; startup is not a replayed
  command. API-only profiles do not spawn children.
- Final Linux and Windows GNU native link/build, full Rust suite, cross-platform
  digest equality, and actual Windows wrapper/Job Object/reboot checks remain
  mandatory controller gates. No target-machine success is claimed here.
- Verify both generated scripts are deployed to existing roots; updating the
  binary alone does not regenerate scripts. Preserve the exact standard account
  and credential-backed task identity. The runbook lists sustained stdout/stderr,
  legacy oversized logs, actual child exit/retry, reconnect reuse, service kill,
  unavailable probe, worker shutdown/crash and reboot checks.
- The 45-second readiness polling budget can include an in-progress bounded
  probe/restart delay. Unready services remain owned for later activation until
  worker shutdown; readiness failure alone is not service termination.
- Existing Unix containment kills process groups on orderly shutdown or Rust
  Drop, not on SIGKILL of the worker itself. Windows Job Object kill-on-close
  provides the abrupt-worker-exit cleanup contract and needs actual Windows
  confirmation.
- Pinned executable approval does not hash scripts passed as fixed arguments;
  operators must keep those local fixture scripts protected and reviewed.

Cargo ownership: finalizer has finished all Cargo invocations and hands exclusive
sequential ownership back to the controller for final gates.

## Fix round 1 — stale foundation wrapper assertion

Baseline: `0088f4fba728f19e60d8c23a8ee66199701d4cdd`.
The controller's full suite found that
`scheduled_task_definition_is_safe_without_installing_it` still required direct
CMD worker execution. Updated only `rust/app/tests/forest_foundations.rs` to check
the pinned PowerShell delegation, wrapper exit status, absence of unbounded CMD
redirection, and the generated logger's fixed paths, rotation/tail limit,
redacted streaming pipeline, actual child status, and 60-second retry.
Production code is unchanged.

Fresh covering command:
`TEST_DATABASE_URL=postgres://forest@127.0.0.1:55439/postgres?sslmode=disable cargo test --locked --manifest-path rust/app/Cargo.toml --test forest_foundations`.
Result: **12 passed, 0 failed**, 0 filtered; compilation 1.80 seconds and test
execution 0.61 seconds. This includes the PostgreSQL schema test and the native
subprocess/init checks. The wrapper check remains generated-source verification;
actual PowerShell execution remains the controller's Windows gate.

Cargo ownership is handed back to the controller; no further Cargo invocation is
active or planned by this finalizer.
