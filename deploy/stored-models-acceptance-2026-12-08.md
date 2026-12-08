# Stored models and Windows LAN sync acceptance

The master downloaded the requested Granite repository to PC01, copied its verified files directly to PC02 over private HTTPS, and repeated the saved provider download on PC02. The dashboard exposes the saved recipe, destination paths, transfer source, file count, and deployment results. No inference was run in this storage acceptance.

## Verified model copies

The repository is `ibm-granite/granite-docling-v2-500m`, pinned to commit `5c755096c2bda47ca448794fb842f758dd959a58`. The immutable recipe SHA-256 is `350b03a2110a36804c6e4c6dc97f24fac6fdfee13cf3bcfc015b53b55ad36420`.

Each copy contains eight files totaling **1,166,733,480 bytes**. Granite Docling uses safetensors. It is not a GGUF package.

| Operation | Worker and resolved path | Master deployment | Result |
| --- | --- | --- | --- |
| Provider download | PC01, `C:\ForestModels\documents/granite-source` | `6ffa82775117f9b3c9bf1369f94ad86000be75310192bfe0` | SUCCEEDED |
| Direct LAN copy from PC01 | PC02, `C:\ForestModels\documents/granite-synced` | `f0a658ebef49c41752d264ae5c6af18c397dee9775336c5f` | SUCCEEDED |
| Repeat saved provider recipe | PC02, `C:\ForestModels\documents/granite-repeat` | `c650b11dd9a73058b8bcabbfbd1ef336ca473f1d3d4f7a7a` | SUCCEEDED |

The operations were submitted through the real master's signed package endpoints. The LAN receipt records PC01 as its source. The repeat-download receipt records no source worker. The LAN copy does not download from the model provider or relay model bytes through the master.

Independent PowerShell inspection checked all 24 files across the three copies against the recipe's exact lengths and SHA-256 values. The files were read-only. The immutable `forest.package.json` markers, worker `state/model-locations.json`, read-only queries of live `state/operations.sqlite`, and PostgreSQL `model_locations` receipts matched. PostgreSQL also retains the saved recipe in `model_packages`.

The approved storage alias `library` points to `C:\ForestModels`. Arbitrary dashboard paths cannot grant new filesystem authority. Worker configuration can approve another drive or folder, and the dashboard selects that alias plus a relative directory. The final download code checks free space on the artifact's destination volume. This trial did not contain a second data drive.

## Commands and dashboard

The current embedded dashboard was checked through its actual browser controls. The command editor is always visible and enables after workers and a compatible local profile are selected. Both workers advertise `powershell-approved`.

Browser-created deployment `ea215f919843a0c0f25a598524514ae003417bad282ff81d` completed on both workers with exit code zero. Each returned a real JSON result identifying `C:\ForestModels` and the `NT AUTHORITY\SYSTEM` execution identity. The refreshed deployment page also shows readable command results and typed stored-model results.

The browser verified saved-recipe selection, the source and destination worker controls, storage alias and directory inputs, and the completed LAN-copy result. The storage operations themselves were submitted through the master API. The refreshed storage form was not used to submit another full copy. A stale page retained assets from an earlier deployment until a full reload; the current embedded page was checked after reloading.

No synthetic fleet, job, or package rows were added. Earlier real deployment history remains visible, including unsuccessful operations.

## Authenticator recovery

Live recovery used the final Linux `9r` binary against a separate temporary acceptance administrator. A mismatched `--confirm` value returned a failure and left account state unchanged. A matching value cleared active and pending secrets, revoked all existing account sessions, and wrote a successful `mfa.local_recovery` audit entry. The previous bearer session then returned HTTP 401. A new login reported no MFA enrollment. The browser also displayed the revoked-session message.

The owner's `admin:dashboard` account has **no active or pending authenticator**. The owner can sign in and create their own enrollment. No acceptance authenticator remains on that account.

Replacement and disable remain protected by fresh verification when an authenticator exists. If it is lost, recovery requires the master's local PostgreSQL authority:

```sh
9r admin recover-mfa --user-id ACCOUNT_ID --confirm ACCOUNT_ID
```

MFA protects actions that can execute commands or alter workers. It does not require the owner to use an authenticator created by this acceptance run.

## Tests and current binaries

The final Rust suite passed with **717 passed, zero failed, and zero ignored** across 17 result sections. It used a disposable PostgreSQL database, which was dropped after the suite:

```sh
cargo test --locked --manifest-path rust/app/Cargo.toml -- --test-threads=1
```

The suite includes negative cases for traversal, duplicate and reserved paths, storage collisions, links, invalid signatures, expired grants, destination identity, certificate mismatch, hash corruption, and durable operation replay. The LAN transport test uses actual TLS and verifies that a wrong certificate fails and redirects are not followed. Linux tests do not establish all Windows filesystem behavior; the real Windows trial adds the successful disk and transfer checks above.

The embedded production dashboard build, Linux release build, and Windows cross-build passed. The Windows build emitted six compiler warnings. It was not warning-free. No Rust source changed after the passing suite.

The master was restarted onto the final Linux binary. `/ready` returned HTTP 200 and both Windows workers reconnected. Signed canary deployment `3affed4ffca78fe09ac8fe3ac56286c9ead146240b304aaf` then replaced PC01 followed by PC02 with the current Windows binary. Both targets succeeded and established new sessions. Independent Azure Run Command inspection confirmed both installed files were 33,994,752 bytes with SHA-256 `ad532115340d89d66b440b0088ab1329be7bf23fd89d34799a6a90596d82d7ab`.

This update verifies signed replacement at the same application version. It does not prove an upgrade between different version numbers. Both workers were online after the update. Their inference runtime health is false because this trial does not configure an inference engine.

## Trial and evidence

This acceptance used the existing authorized group `forest-sync-win-20261208-002019` with exactly two Windows Server 2025 VMs. Both run their managed worker tasks as SYSTEM. No additional resource group or VM was created during final verification.

The full resource group deletion timer is active for **December 8, 2026, at 1:50:19 p.m. IST** (`2026-12-08T08:20:19Z`). The workers and their stored model copies disappear when the group is deleted. The master and PostgreSQL receipts remain on this machine.

Private evidence is retained outside the repository at `/home/ghostrider/.local/state/forest-windows-acceptance/20261208-002019/`. Do not publish this directory; other files in it contain acceptance credentials and enrollment material.

Relevant non-secret result files are `model-acceptance-result.json`, `disk-inspection-result.json`, `PC01-disk-verified-v2.json`, `PC02-disk-verified-v2.json`, `postgres-location-inspection-v2.json`, `dashboard-command-result.json`, `test-results.json`, `cargo-test-final.log`, `final-worker-update-results.json`, and `mfa-recovery-results.json`.

The earlier disk-inspection script incorrectly treated a nested PowerShell 5 JSON array as a failed check. Version two corrected the instrument and verified all files. The version-one output is not acceptance evidence.

## Remaining limits

- The model files were verified without starting Granite or another inference engine. CPU inference and GPU inference are separate tests. GPU offload, GGUF performance, and ComfyUI generation remain unverified.
- Custom HTTPS URLs are implemented and validated by tests. This live trial used the Hugging Face importer; it did not exercise a separate custom model host or a second physical storage volume.
- The Azure private subnet verifies direct routed LAN transport. It does not establish behavior across Wi-Fi access points with client isolation. Separate networks need private routing, a VPN, or repeat provider downloads. Outbound WSS handles master control behind CGNAT; it does not connect unrelated private LANs.
- The source limits LAN concurrency to eight. A separate LAN bandwidth limit is not implemented. Signed package-scoped grants are valid until expiry and support the package's authorized files; each HTTP request does not consume the grant.
- The successful SYSTEM startup tasks do not prove startup under every standard-user or domain GPO configuration.
- The master's tunnels are temporary transport. Production requires a stable HTTPS/WSS hostname. No Cloudflare Workers runtime is used.
- S3/R2 media delivery is not configured. Image, speech, and video delivery are not part of this storage acceptance. No video generation was called.
- The user's Telegram ID remains bound and the current webhook was registered. A real human bot conversation remains unverified.
- Independent review did not run. Initial subagent starts and the final read-only retry all failed before execution with “Selected model is at capacity.” The review gate remains blocked. Passing tests do not replace an independent review or establish production approval.

For configuration and the owner's next actions, see [Download and sync stored models](stored-models.md) and the root `.env.example`. The live frontend is `http://localhost:20127/login`.
