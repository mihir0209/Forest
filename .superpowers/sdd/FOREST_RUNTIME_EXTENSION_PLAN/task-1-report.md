# Task 1 report: general fleet and recovery

## Delivered

- Worker IDs now accept 1–64 ASCII letters, digits, `_`, and `-`, with an alphanumeric first character. Existing `PC01`–`PC14` IDs remain valid across Rust validation, PostgreSQL, Telegram parsing, and Windows setup.
- PostgreSQL schema version 10 adds a portable worker CHECK and additive migration logic that detects and removes the legacy PC01–PC14 CHECK regardless of its generated or custom name. Existing worker rows are preserved. Deployment batch and failure limits are independently bounded at 256 and 10,000; target count is bounded at 10,000.
- Master scheduling retries initial and transient recovery failures with bounded backoff, clears readiness and transports, invalidates retained owner connections, refuses to steal a live advisory lock, fences old sessions on every successful reacquisition, and supervises delivery tasks.
- Docker native health checks use `9r healthcheck`, probing `/ready` when `DATABASE_URL` or `POSTGRES_URL` is configured and `/api/health` for gateway-only operation.
- `FOREST_CONTROL_URL` overrides the protected worker JSON endpoint on startup and signed reload, with the same strict WSS validation.
- Windows worker restart policy is sustained but bounded (999 retries at one-minute intervals); startup logs rotate at 16 MiB. systemd master/worker units have restart-rate and journald log-rate bounds.
- Dashboard worker links use a static `/cluster/worker?id=<worker-id>` route, so arbitrary valid IDs do not require generated per-ID pages. The embedded UI manifest and browser acceptance script use the new route.
- Rollout request body limit was raised to accommodate the independent 10,000-target/256-batch bounds while retaining a finite cap.

## Focused verification

All commands ran from `rust/app` with `--locked`; PostgreSQL tests used `TEST_DATABASE_URL=postgres://forest@127.0.0.1:55439/postgres?sslmode=disable`.

- `cargo test --locked --lib worker_ids_are_portable_and_not_limited_to_the_original_fleet -- --nocapture` — passed (1/1).
- `cargo test --locked --lib runtime_control_url_override_is_validated_and_keeps_json_default -- --nocapture` — passed (1/1).
- `cargo test --locked --lib native_probe_ -- --nocapture` — passed (2/2).
- `cargo test --locked --lib rollout_limit_tests -- --nocapture` — passed (2/2).
- `cargo test --locked --lib lifecycle_commands_match_the_shared_request_contract -- --nocapture` — passed (1/1).
- `cargo test --locked --lib windows_worker_task_has_sustained_bounded_restart_policy -- --nocapture` — passed (1/1).
- `cargo test --locked --lib migrates_unnamed_legacy_worker_check_without_resetting_rows -- --nocapture` — passed (1/1, PostgreSQL).
- `cargo test --locked --lib scheduler_reacquires_after_owner_connection_loss_and_fences_same_owner_sessions -- --nocapture` — passed (1/1, PostgreSQL).
- `npm run build` — passed.
- `node scripts/build-embedded-ui.mjs` — passed; 9 cluster routes and 26 referenced scripts/styles validated.

`cargo fmt --manifest-path rust/app/Cargo.toml -- --check` reports extensive pre-existing formatting differences across unrelated repository files; no formatter rewrite was applied.

## Scope and follow-up

The full Rust suite, release build, browser acceptance run, and physical worker checks remain controller-owned. The embedded UI was rebuilt in place for the new static worker route. No cloud or VM actions were performed by this task.
