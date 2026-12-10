# Task 1 implementation report

## Scope and outcome

Implemented the authenticator, 48-hour dashboard/session assurance, Fleet liveness, and user-chosen model installation changes on the existing `master` checkout. This task changes source and current documentation only. The controller owns build, generated embedded UI, remote push and production deployment. No subagents, tests, builds, device exploration, cloud operations or production data mutations were performed by this task.

Authority: `task-1-brief.md` and the maintenance plan's Authority and global constraints. Read root `AGENTS.md`, the complete `FOREST_CLUSTER_SPEC.md`, and the installed Next guides for server/client components and static exports before frontend edits.

## Root causes and evidence limits

- MFA verification applied the active secret's persisted counter to the pending secret too. A valid pending-secret code could therefore fail when its time counter was equal to or below the active secret's last accepted counter. Disable also left counter/attempt history behind. The single old error combined invalid and replayed codes, so a wrong code was described as possibly reused without evidence.
- This cross-secret defect does **not** establish the cause of the user's current screenshot failure. The controller reported that the affected account currently has MFA disabled, no active secret, a pending enrollment and a counter older than the current time. The controller also reported server NTP enabled. No account reset, secret inspection/use, time adjustment or TOTP window expansion was performed. Latest-pending-entry and phone automatic-time guidance are now explicit.
- TOTP source inspection found the expected HMAC-SHA1, eight-byte big-endian counter, dynamic truncation, decimal modulus and zero padding. Existing RFC vector coverage is present in source; it was not executed. No algorithm defect was identified by inspection.
- Persisted dashboard sessions, signed JWTs and cookies previously used one hour, while assurance checks and UI text used five minutes. Several clients independently added a hardcoded five-minute duration instead of showing a server-derived expiration.
- Fleet APIs previously serialized persisted worker status/telemetry directly. Historical registrations could retain active pointers and loaded inventory after the corresponding sessions had been fenced. Recovery did not clear all orphan pointers. The controller's production observations reported December 8 heartbeats for the old PC01/PC02 rows and no active worker sessions; this task did not independently query production.
- Custom downloads were inside an advanced details panel, started with Granite-specific defaults and imported the repository's artifacts together. There was no file preview/selection step. The signed catalogue also needed a direct path into its existing deployment form.

## Changes

### Authenticator and session policy

- `rust/app/src/cluster/security.rs`: introduced the 172,800-second session policy. Persisted session expiry, JWT `exp`, response TTL and expiry epoch use the same issuance timestamp. Principals carry the persisted session expiration.
- Inspected bootstrap login in `routes.rs` and the shared session issuance path, plus OIDC session/cookie use. They already use the same issuer and cookie response; route rewrites were unnecessary. Existing sessions retain their stored expiry; the 48-hour login lifetime applies to newly issued sessions.
- `rust/app/src/cluster/security_api.rs`: cookie Max-Age comes from issuance TTL with a policy cap. Session status exposes `session_expires_at`, `mfa_expires_at` and `mfa_ttl_seconds`; assurance expires at the earlier of session expiration and verification plus 48 hours. Transactional checks retain active-account, enabled-MFA, nonrevoked session, future-time rejection and expiry enforcement.
- Pending-secret verification uses its own counter history, then promotes the secret and counter atomically. Active-secret matches still require a counter newer than the last accepted one. Exact replay, superseded older matches and mismatching codes have distinct errors. The existing row lock, five-attempt window, committed failed-attempt accounting, audit and rotation session-assurance invalidation remain.
- Finish Enrollment sends `enrollment: true`, so an active-secret code cannot be accepted as completion of a new pending enrollment. Source searches found one `verify_mfa` caller, the HTTP handler; its new argument is supplied. Existing tests do not call this helper directly.
- Disable clears secrets, replay counter and attempts/window together, then revokes all sessions as before. No existing user state was modified during implementation.
- `rust/app/src/cluster/deployments.rs`: lifecycle assurance uses the same 48-hour limit and session cap. Existing fixture/expired-assurance expectations were adjusted without running tests. Static bootstrap authority still does not acquire user MFA assurance.
- `rust/app/src/cluster/telegram_setup.rs`: linked authorization expiration uses the same session/verification cap. Authorization responses return their actual expiration. Existing two-minute, single-use operation confirmations remain unchanged.
- `rust/app/src/cluster/lifecycle_api.rs`: removed obsolete five-minute registration error text.
- `src/app/cluster/AccountSecurity.js`, `TelegramSetup.js`, `DeploymentWorkspace.js`: use server expiration values and show current policy/expiration. Enrollment explains the latest pending secret and automatic phone date/time/timezone. Manual secret entry and the existing `otpauth` link remain; no QR dependency was added.

### Fleet liveness and history

- `rust/app/src/cluster/store.rs`: worker projection derives `connected` from the current active registered session, this master's owner, matching nonrevoked/unexpired worker credential, fresh master ownership and heartbeat within 20 seconds. A persisted online flag alone is insufficient. Future heartbeat timestamps are not projected as current.
- The response supplies `telemetry_current`, projects offline/runtime state truthfully, removes stale active pointers from the response, exposes no active jobs while offline and projects historical inventory as not loaded. Historical metrics and verified inventory remain available.
- Revocation clears the active pointer. Disconnect clears loaded flags before clearing only the matching active pointer, preserving replacement-session isolation.
- `rust/app/src/cluster/scheduler.rs`: recovery fences prior sessions, clears active pointers/runtime state and loaded flags without deleting registrations, keys or job history. Tick fences stale sessions and clears orphan, foreign, revoked or expired-credential pointers before clearing noncurrent loaded flags.
- `src/app/cluster/page.js`: Fleet defaults to connected workers. Explicit All registrations and Offline / historical registrations filters preserve access to old machines. Offline metrics are labeled last report, active jobs/load state are unavailable, and inventory is labeled last verified. The worker detail page already reuses `WorkerInfo`, so it inherits these labels without a duplicate edit.

### User-chosen model files and signed catalogue install

- `rust/app/src/cluster/package_import.rs`: accepts `owner/repository` or a public root `https://huggingface.co/owner/repository` URL; rejects additional path/query/fragment/credential injection. Branch/tag/commit resolution yields an immutable 40-hex commit. Metadata bounds remain 4 MB and 4,096 entries.
- Added metadata preview before recipe preparation. The user chooses exact supported paths; preparation validates the selection against the pinned commit and hashes/prepares only those files. The 128-file cap, exact sizes, SHA-256 checks, bounded small-file hashing and controlled HF redirect hosts remain. Empty selection preserves the previous importer API behavior for existing clients; the new UI requires at least one explicit selection.
- `rust/app/src/cluster/packages_api.rs`: extended the existing HF endpoint with preview and selected files. Preview/preparation retain the existing admin/MFA admission. The existing recipe validation endpoint still checks metadata and source allowlists; no signing, transfer or LAN implementation was replaced.
- `src/app/cluster/StoredPackages.js`: no Granite repository/directory defaults; primary source/revision/file/target/storage controls. HF preview selects nothing automatically, and recipe preparation uses the immutable preview commit plus selected files, then requests the existing validation endpoint's digest. Changing source/file selection invalidates prepared metadata and previous LAN location selections. Custom HTTPS metadata and saved recipes remain available.
- Target controls show registered workers, offline wait-for-reconnection status, advertised storage aliases and meaningful no-worker/errors. User supplies the destination path/alias. The existing Download action and backend confirmation are used; no extra download approval checkbox was added. Existing direct LAN sync remains available for the exact recipe digest and verified source receipt.
- `src/app/cluster/surfaces.js`: the custom install card appears expanded before the catalogue. Signed artifact models with files link directly to INSTALL_MODEL and SWITCH_MODEL with exact model/version preselected. Endpoint integrations have profile/configuration guidance and an integration setup link instead of file-download actions.
- `src/app/cluster/DeploymentWorkspace.js`: the exact query model/action are applied on initial load and client-side query changes. Existing target/canary/batch/source and confirmation policy remains. Storage copy explicitly distinguishes verified download from inference runtime activation.

### Documentation

Updated `docs/access-and-telegram.md`, `docs/getting-started.md`, `deploy/cluster-security.md` and `deploy/model-lifecycle.md` for the 48-hour session/assurance cap and enrollment guidance. Historical acceptance reports were left intact. Existing one-hour deployment/artifact grants and two-minute confirmation windows are separate policies and remain unchanged.

## Self-review and commands actually run

- Source reads/searches used `cat`, `sed`, `rg`, `git grep`, `git diff`, `git status` and `git check-ignore`; inspected relevant auth bootstrap/OIDC/session issuance, TOTP, revocation, Fleet recovery/disconnect, model registration/runtime, recipe validation and transfer code.
- `git grep -n 'verify_mfa'` found only the helper definition and updated HTTP caller. `rg` searches for Principal/LifecycleActor construction found the constructors/fixtures updated with expiry. Searches for old MFA five-minute hardcodes found none in the affected live cluster policy/UI; unrelated OAuth timers and one-hour operation grants remain.
- Inspected the current diff for session cap consistency, committed denied MFA attempts, pending-secret independence, replay preservation, session ownership, replacement-session disconnect ordering, credential expiry, offline inventory/metrics labeling, pinned HF metadata, exact selected-file preparation, recipe digest invalidation and endpoint-versus-artifact catalogue actions.
- Edits used `apply_patch` and local Python text-edit scripts. `git diff --check` passed during editing and again before commit. Only task-owned source/docs and this requested report were staged; the report is force-added because `.superpowers/sdd/.gitignore` ignores local planning outputs.
- No Cargo, npm build, test/lint suite, browser/device automation, dependency installation, network/cloud or production database command was run by this task. No tests were authored. Existing test source expectations were updated only where they directly represented the revised assurance policy or accepted HF URL behavior.

## Limitations and controller handoff

Source inspection and diff formatting are complete. Compilation, generated UI export, native build and runtime behavior remain unverified by this task and belong to the controller. Automated tests are explicitly waived; this report makes no test-pass claim. The screenshot's precise failed-code cause is unproved, and no user secret was consumed or reproduced. No runtime architecture, worker credentials, historical jobs, account roles, origin/CSRF controls, secure-cookie policy, source allowlists or single-use confirmation policy was intentionally changed beyond the requested fixes.

## Compile correction after controller build

The controller reported that the Next/embedded UI export passed, then Rust failed with E0277 because the existing PostgreSQL dependency features do not provide `FromSql` for `DateTime<Utc>`. Corrected `assurance_expiry` to select the floored epoch of the same `least(session expiry, verification + 48 hours)` expression as `bigint`, read `i64`, and convert with checked `chrono::DateTime::from_timestamp`. This follows the existing session-principal timestamp pattern without adding dependencies or changing assurance admission predicates. Source/diff inspection and `git diff --check` passed; this task ran no tests or builds. Only this Rust source and report correction were staged; the controller-owned generated `rust/app/ui/.gitkeep` deletion was left untouched. The controller owns the Rust rebuild and its result remains pending.
