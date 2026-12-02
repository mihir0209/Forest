# Task 2 — durable Forest master

Status: implementation and verification complete. Base: `8deb6fc869442a348d00cb657932218637a9af21`. Branch: `codex/forest-cluster`.

## Implementation and file map

- `rust/app/src/cluster/mod.rs`: shared `Arc<Cluster>` with the existing owning `Arc<PgLivePool>`, durable master owner identity, readiness gate, bounded transport registry, event broadcast. The registry transports commands only; PostgreSQL authorizes sessions, jobs, attempts, and leases.
- `cluster/schema.rs`: additive version 6 migration: `cluster_master`, session owner/credential/registration columns, worker runtime health/capacity, job cancellation flag and bounded attempt limit. Existing gateway tables and cache/write-behind semantics remain unchanged. The foundation migration test's expected version is updated to 6.
- `cluster/protocol.rs`: exact v1 envelope, worker frame type/version/timestamp/size validation, 256 KiB WebSocket message cap, cryptographically random 192-bit credentials/IDs, SHA-256 credential hashing. Worker AUTH, inventory, heartbeat and job frames use text JSON; binary messages are rejected.
- `cluster/store.rs`: transactional credential enrollment/exchange/revocation, session fencing and inventory validation, stable-actor job admission/idempotency/quotas, owner-scoped reads, durable events, cancellation, sequence and attempt/lease validation. Enrollment is single-use, expires after 15 minutes, and exchanges for a reconnect credential; tokens are never placed in URLs or logs. Re-enrollment rotates/revokes previous credentials and fences existing connections.
- `cluster/scheduler.rs`: schema/database-specific lifetime-held PostgreSQL advisory lock, durable owner row checked in all mutations, asynchronous recovery, independent health/reconciliation loop, transactional SKIP LOCKED reservation, exact model/version/runtime catalogue matching, loaded-model preference, per-actor fairness penalty and age priority, runtime/heartbeat/drain/VRAM/disk/slot checks, attempt/deadline limits, safe lease expiry, reset-before-retry, transactional failure outbox events.
- `cluster/ws.rs`: `/ws/v1/workers`, Authorization Bearer + `x-worker-id` or a first AUTH frame, 5-second AUTH timeout, 10-second REGISTER timeout, independent 20-second heartbeat timeout, bounded queues and socket write timeouts, credential/session fencing, REGISTER/RECONCILE and heartbeat LEASE_RENEW. AUTH_OK advertises 5-second heartbeat and 20-second stale interval.
- `cluster/api.rs`: exact `/ready`, `/v1/admin/workers`, `/v1/admin/workers/{id}`, `/v1/admin/workers/enroll`, `/v1/admin/workers/{id}/revoke`, `/v1/jobs`, `/v1/jobs/{id}`, `/v1/jobs/{id}/events`, `/v1/jobs/{id}/cancel`. Explicit existing admin token or verified expiring dashboard HS256 session; ordinary jobs also accept validated gateway API keys with stable owner/key identities and model restrictions. Cookie mutations require same-origin Origin. Cluster routes do not inherit gateway permissive CORS/default-open management auth.
- `routes.rs`: one asynchronous recovering Cluster per router, shared through `Extension<Arc<Cluster>>` on the complete router for Task 4, without changing `AppState`. SQLite gateway remains available; cluster readiness returns 503 without PostgreSQL.
- `db_pg.rs`: narrow broadcast subscription from the existing schema-scoped LISTEN/NOTIFY listener for transactionally emitted `cluster:job` hints. SSE additionally polls, so missed notifications are harmless.
- `tests/forest_master.rs`: protocol/security, durable PostgreSQL, competing reservations, session/attempt/lease/sequence fencing, quotas/deadline/retry, loopback real WebSocket and HTTP SSE tests. No mobile tests were authored; ARTEMIS does not apply.

## Interfaces for subsequent tasks

- Obtain the existing `Arc<Cluster>` using Axum `Extension`; do not construct a second master for gateway calls. `Cluster::new(Option<Arc<PgLivePool>>)` is useful for explicit integration/tests; `start()` asynchronously recovers and schedules. `recover()` acquires single-master ownership explicitly. `is_ready()` gates traffic.
- `submit(actor, idempotency_key, request)` accepts `{workload,model_id,model_version,input,deadline_seconds?}`. Workload is one of `text/image/video/embedding`; exact model/version/workload must exist and not be deprecated. Default deadline is 300 seconds, accepted range 1–3600. Request maximum is 128 KiB. User quota policy keys are `max_concurrent` (default 4, cap 100) and `daily_jobs` (default 1000, cap 100000). Admission serializes on the durable user row. Idempotency is scoped to stable actor and compares the entire original JSON request.
- `job(actor,id)`, `jobs(actor)`, `cancel(actor,id)` enforce owner identity. `events(job,after)` is the internal durable page reader (256 rows); HTTP authenticates ownership before using it. Events use the independent globally increasing `job_events.id`, rather than worker `seq`. Last-Event-ID must be nonnegative and, if nonzero, belong to this job. Subscribe-before-read plus periodic polling and terminal re-draining avoids replay/tail gaps.
- `reserve()` returns job/worker/session/attempt/lease IDs, exact model/version, original `request`, RFC3339 `deadline_at`, and `lease_seconds:20`. The production scheduler wraps this as `JOB_ASSIGN`.
- Worker first-frame AUTH is `{v:1,type:"AUTH",session_id:"",ts:<RFC3339>,worker_id,token}`. Header auth is `Authorization: Bearer <credential>` and `x-worker-id`. Worker connections must have no query string and no Origin header. Production workers use verified WSS; loopback WS is only test evidence.
- AUTH_OK sets the server `session_id` and includes `reconnect_token` only for enrollment exchange. Persist that token securely before reconnecting. A new connection fences the old session. All subsequent frames must use the current server-issued session ID.
- REGISTER includes `models` entries `{model_id,version,manifest_sha256,runtime_version,verified:true,is_loaded}`, plus nonnegative `vram_total_mb`, `vram_free_mb`, `disk_free_bytes`, `capacity` (1–64), `runtime_healthy`. Entries must match an existing nondeprecated model/version/hash/runtime catalogue row; registration never creates model catalogue rows. `active_attempts` may include worker journal observations.
- RECONCILE includes the durable current-session valid `attempts`, `unknown_attempt_action:"cancel"`, and journal observations. A reconnect uses a new session: old journal attempts must stop, and old leases remain reserved until safe expiry. This favors safety and bounded retry over resuming an old session's execution. No assignment is regenerated merely because a socket reconnects.
- HEARTBEAT may update `vram_free_mb`, `disk_free_bytes`, `runtime_healthy`; valid current-session, noncancelled, unexpired assigned leases renew to the earlier of deadline or 20 seconds. LEASE_RENEW returns the exact renewed lease/attempt IDs and expiries. Job traffic never substitutes for heartbeat.
- Job frames carry `job_id,attempt_id,lease_id,seq`; seq begins at 1 for each attempt and increments by exactly one across ACCEPT/TOKEN/PROGRESS/COMPLETE/FAILED. Duplicate accepted seq is ignored; gaps and stale sessions/attempts/leases are rejected. TOKEN_BATCH requires `tokens` array. JOB_COMPLETE stores `result`. Cancellation acknowledgment is `JOB_FAILED` with `cancelled:true`; success/token/progress cannot release a cancelled lease. On local failure/rejection the worker must have stopped execution before sending FAILED/REJECT. Then the master can safely release/retry.
- `OP_PROGRESS/OP_RESULT` are recognized protocol types but operation execution/results remain fail-closed at this phase; Task 5 must add signed durable operation lifecycle handling rather than trusting arbitrary operation frames.
- Admin token identity is `admin:token`, dashboard identity `admin:dashboard`, ordinary keys use `owner:<owner_ref>` or `api-key:<id>`. These are coarse existing-auth identities; Task 7 owns full RBAC/MFA/user principal integration.

## Rulings and safety boundaries

- Use exact `/ready` and `/v1/admin/workers` contract per controller correction; no `/readyz` or `/api/cluster` aliases.
- Lifetime-held advisory locking is per database/schema. The owner connection is marked non-reusable, so cancellation/drop closes it rather than returning a locked PostgreSQL session to the pool. A second live master fails recovery/readiness and does not fence the first master's sessions. Recovery fences only prior-owned active sessions and preserves unexpired leases.
- Inventory is authenticated worker attestation matched to the catalogue, not independent cryptographic/hardware proof. Task 5 owns signed install/operation enforcement; Task 3 must prove GPU offload before marking runtime healthy. Tests cannot establish those production facts.
- On scheduler/database/ownership errors the master fails closed; a permanently stopped master requires process restart rather than speculative in-memory recovery. Gateway behavior remains independent.

## Verification evidence

All log paths below are relative to `/devspace/Projects/Forest/.superpowers/sdd/FOREST_IMPLEMENTATION_PLAN/`. TEST_DATABASE_URL is supplied per command only; global DATABASE_URL was not changed.

1. Initial RED: `cargo test --manifest-path rust/app/Cargo.toml --test forest_master` → missing `Cluster`/`protocol` interface, recorded in `task-2-red.log`.
2. First compile boundary: `cargo test --manifest-path rust/app/Cargo.toml --test forest_master --no-run` → `Finished test profile ...`, executable produced; `task-2-build.log`.
3. Initial sandbox run: `TEST_DATABASE_URL='postgres://forest@127.0.0.1:55439/postgres?sslmode=disable' cargo test --manifest-path rust/app/Cargo.toml --test forest_master -- --nocapture` → `2 passed; 3 failed`, PostgreSQL TCP connect failures. `task-2-focused.log`. Reran with proper socket escalation.
4. First escalated run, same command → `2 passed; 3 failed`. `task-2-focused-escalated.log` retains actual RED product evidence: PostgreSQL numeric inference rejected i64 VRAM parameter, and teardown DROP SCHEMA deadlocked with an active WebSocket disconnect transaction. Fixed with explicit bigint parameter casts and post-lock fresh-snapshot capacity check; teardown waits for server handler ownership to end.
5. Same escalated command → `test result: ok. 5 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.31s`. `task-2-focused-2.log`.
6. Final focused command: `TEST_DATABASE_URL='postgres://forest@127.0.0.1:55439/postgres?sslmode=disable' cargo test --manifest-path rust/app/Cargo.toml --test forest_master -- --nocapture` (with approved socket escalation) → `test result: ok. 5 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.15s`. `task-2-final-focused.log`.
7. Final full serial command: `TEST_DATABASE_URL='postgres://forest@127.0.0.1:55439/postgres?sslmode=disable' cargo test --manifest-path rust/app/Cargo.toml -- --test-threads=1` (with approved socket escalation) → 420 library + 405 binary + 11 foundations + 5 master + 4 PostgreSQL + 1 rate-limit benchmark = 846 passed, 0 failed; doc tests 0; no warnings. Full per-target result lines and raw output are preserved in `task-2-full.log`.
8. `git diff --check` → exit 0, no output.

## Self-review

- Corrected a transport attachment race: attachment validates and locks the durable session/worker before installing a sender, while enrollment/reconnect/revocation fence old transports within the serializing transaction.
- Corrected replay/tail terminal handling: after observing terminal job state, SSE drains again until empty and pages past 256 events before closure.
- Corrected candidate selection snapshot safety: after locking the worker, use a fresh READ COMMITTED statement to recompute active lease capacity/VRAM before inserting a reservation.
- Restricted every registered-session frame/heartbeat to a fresh (<20-second) worker heartbeat. Worker messages cannot resurrect an already stale registration.
- Runtime heartbeat and socket writes have independent limits. A slow socket cannot indefinitely pin the receive loop past stale timeout.
- Normalized attempt status event payloads, used retryable INTERRUPTED status rather than premature terminal error for a worker failure, and emitted RFC3339 assignment deadlines.
- Added a 300-token-batch live WebSocket/SSE test so multi-page replay/tail and terminal closure are exercised through production handlers rather than fabricated event rows.

## Unverified gates and concerns

- Windows Task Scheduler/DPAPI, real worker runtimes, GPU offload, model signature/install proof, fleet networking, Render/VPS reverse-proxy WSS deployment and actual inference hardware were not exercised. No fixture is claimed as hardware proof.
- This phase intentionally does not implement signed model operations, media transport/delivery, later RBAC/MFA, dashboard or gateway translation; their owning later tasks must consume these durable interfaces.
- The existing unrelated full-suite process-env race (`sso_misc_api` / `usage_extra_api`, `NINEROUTER_TRANSLATOR_LOGS_DIR`) is not edited. Final full-suite evidence is serial as permitted by the brief.

## Commit

Committed after final verification; see the Task 2 completion message for commit ID.
