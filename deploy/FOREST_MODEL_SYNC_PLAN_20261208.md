# Forest model storage and LAN sync

Goal. The master imports a pinned model recipe, downloads its files to a chosen worker location, then copies those verified bytes directly to another worker on its private LAN. The dashboard exposes each operation and location. An unavailable authenticator has a local recovery path. Worker commands have a visible editor.

## Global constraints

- Work in the current dirty checkout. Preserve existing edits and staging. No commits, tags, pushes, new worktrees or unrelated cleanup.
- Keep orchestration in the Rust 9r binary and embedded Next dashboard. Build on signed operations, fenced sessions, PostgreSQL and worker SQLite.
- Model storage is separate from runtime readiness. Downloading a repository does not prove inference compatibility or GPU readiness.
- No inference substitution, mock runtime records, paid video generation or credential output.
- A single additional Azure resource group with two Windows VMs is authorized. Arm full-group TTL deletion before provisioning. Choose eight hours to cover builds and acceptance, never extend previous trials.
- Bare sequential Cargo with --locked. No RUSTFLAGS or coordinator bypass. Serialize UI and Rust builds.

## Task 1. Recovery and command discovery

Add local CLI MFA recovery with explicit account confirmation, audit and session revocation. Restore the acceptance account to an unenrolled state after verification. Make the command editor visible and explain locally approved profiles without relaxing permissions.

## Task 2. Stored model package domain and fetch

Introduce immutable recipes with pinned commit, file lengths and SHA256. Import Hugging Face metadata and bounded small files. Support custom HTTPS file URLs. Use safe worker-approved storage aliases and relative paths. Persist resolved locations and recipe to disk, SQLite and PostgreSQL. Execute through existing signed operation transport. Keep inference manifests unchanged.

## Task 3. Direct LAN sync

Opt-in private LAN HTTPS listener with a persistent private certificate. Pin the certificate in the signed destination operation. Serve only a signed, short-lived, destination-IP-bound, package-scoped grant. No arbitrary paths or model bytes over master WSS. Verify destination lengths and hashes. Preserve source provenance and byte counts in typed receipts. Repeat a provider recipe is an explicitly separate operation.

## Task 4. Dashboard and acceptance

Guided repository/custom URL import, storage root and path inputs, fetch/sync/repeat controls and readable progress/results. Negative tests cover traversal, links, source redirects, expiry, signature, IP and certificate mismatches, hash corruption, replay and storage collisions. Run full Rust tests and embedded production build. Use the master to download ibm-granite/granite-docling-v2-500m on worker one and sync to worker two. Independently inspect both disks, local records and DB receipts. Verify browser controls and leave the frontend available.

## Evidence and rulings

The full FOREST_CLUSTER_SPEC.md was read before edits. Existing model registration records manifests but does not resolve repositories. Existing acceptance enabled an authenticator the user did not import. Existing command input is hidden until a compatible profile is selected.

Subagent implementation and design dispatches failed before execution with capacity errors. No independent review has run. Continue implementation sequentially. Independent review and a production-ready verdict remain blocked until a reviewer actually runs.

## Acceptance checkpoint, December 8

All four tasks have passing operational acceptance. The real Granite download, direct LAN sync and repeat provider download succeeded on two Windows workers. All 24 file hashes and lengths across three copies matched the recipe, local JSON, SQLite and PostgreSQL. The final Rust suite passed 717 tests. The embedded dashboard and Linux/Windows builds passed, and both workers received the final signed binary update. Local CLI MFA recovery and real browser command execution passed.

The precise receipts and remaining limits are recorded in [Stored models and Windows LAN sync acceptance](stored-models-acceptance-2026-12-08.md). Initial independent-review dispatches and the final read-only retry failed before execution at model capacity. The review gate remains blocked and the review package is retained in this plan's workspace. Operational success does not imply GPU, CPU inference, media delivery, standard-user startup or production approval.
