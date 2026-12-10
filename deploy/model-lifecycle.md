# Signed worker model lifecycle

Forest model management uses the existing Rust `9r` master and PC worker. PostgreSQL stores registered signed manifests, rollout targets, signed envelopes, operation progress and audit events. Workers verify an envelope against their pinned deployment key before accepting it, and verify it again before applying its effects. Operations remain attached to a target worker and are fenced to its current authenticated session.

## Trust and configuration

The master signing service reads `WORKER_SIGNING_PRIVATE_KEY` and/or `WORKER_SIGNING_PUBLIC_KEY`. Key material is base64 or PEM-encoded Ed25519 PKCS#8 private key and raw 32-byte or Ed25519 SPKI public key. The configured pair must match. The master may run with only the public key: this is verification-only mode, where lifecycle changes require externally signed envelopes supplied in `pre_signed`. A missing signing service fails closed before a deployment is written. A signing hook is deliberately not loaded from API input.

`MODEL_REPO_BASE_URL` adds one approved artifact repository prefix on the master. Worker `config/worker.json` has an additive `lifecycle` section:

```json
{
  "lifecycle": {
    "repository_bases": ["https://models.example.net/approved/"],
    "max_bytes_per_second": 16777216,
    "max_storage_bytes": 1099511627776
  }
}
```

Each worker must receive `config/deployment-public.pem` through the trusted enrollment/administration path before lifecycle operations are accepted. Repository URLs are HTTPS-only and must match an approved origin and path prefix. Redirects are checked at each hop against the worker's approved repository prefixes. Hugging Face downloads use a restricted HTTPS host list. Presigned URLs are scoped by the operation signature and expire exactly with the operation, with at most one hour of authorization. They are bearer capabilities: the worker and master persist progress and bounded error codes, never the full URL or query string in audit records.

No key is generated or silently installed by the worker. Keep private signing keys off workers. When the master is offline-signer-only, sign canonical operation JSON externally, provide exactly one distinct envelope for each selected worker in `pre_signed`, and ensure each envelope binds the requested action/model/version and expires no later than the deployment.

## Signed data and runtime profile

Manifests are Ed25519-signed over recursively key-sorted UTF-8 JSON. They bind `model_id`, `version`, `workload`, `runtime`, `runtime_version`, `min_vram_mb`, `min_disk_bytes`, optional `execution_vram_mb`, and every artifact's relative path, byte length, SHA-256 and `source_id`. Versions are immutable. The current implementation accepts `llama.cpp` text/embedding manifests with `.gguf` files and `comfyui` image/video manifests with `.safetensors`, `.json`, or `.gguf` files; unsupported archives and executable/pickle file types are rejected.

`execution_vram_mb` is the optional Task 4 loaded-model/KV headroom profile (JSON integer 0 through 1,048,576). Null or noninteger values are rejected. If omitted, the full `min_vram_mb` is used for loaded reservations. Cold admission still reserves the full minimum. Runtime inventory is refreshed after installation, and an installed model remains inactive until an explicit signed switch succeeds its health check.

Paths are portable ASCII relative paths. Parent/absolute/drive/UNC forms, separator tricks, Windows reserved names, case-colliding and prefix-colliding entries, symlink/reparse components, unexpected staging files, and unsafe extensions are rejected. Artifact bytes are size-bounded and hashed. Range resumes revalidate the saved prefix against the repository before fetching the remainder. Installs are staged under an operation ID, fsynced, made read-only and atomically renamed to `models/<model_id>/<version>`; an existing version cannot be overwritten with different signed content. If interruption leaves a complete or partially read-only staging tree, the same operation verifies the signed staged manifest, tree contents, lengths and every file hash before finishing the immutable pass and rename. Invalid frozen staging fails closed; recovery never makes arbitrary read-only files writable.

## Admin API flow

Routes are under the existing authenticated admin API and retain its Origin/cookie CSRF checks. Responses use `Cache-Control: no-store` where they contain lifecycle data. Sensitive actions require fresh actor-bound admin MFA assurance as well as an actor-bound, request-bound, one-use confirmation that expires in 120 seconds. The persisted cluster session supplies the account, current role, and verified MFA timestamp. A static automation token does not provide fresh MFA assurance.

The service accepts a non-deserializable `LifecycleActor`; its private MFA timestamp must be less than 48 hours old, cannot be in the future, and is capped by its persisted session expiry at confirmation or execution. Session revocation and role checks are re-evaluated transactionally. Request flags and headers cannot assert MFA assurance. The dashboard obtains assurance through its authenticator verification flow before confirmation and execution.

- `GET /v1/admin/models` lists the registered catalogue. `POST /v1/admin/models` registers a `SignedManifest`; repeated registration of the exact same identity and digest is idempotent, while a different digest for the same model/version is rejected.
- `POST /v1/admin/operations/confirm` accepts the exact proposed deployment JSON and returns `{ "confirmation": "...", "expires_in": 120 }` for actions other than `GET_STATUS`. Include that token as `confirmation` in `POST /v1/admin/deployments`.
- `POST /v1/admin/deployments` accepts `action`, exactly one of `workers`, `lan_group`, or `all`, optional model/version, optional `canary_worker_id`, `batch_size` (default 2, maximum 256), `failure_threshold` (default 1, maximum 10,000), `expires_in` seconds (default 3600), and install `sources`. Worker IDs use 1–64 ASCII letters, digits, underscores or hyphens, beginning with a letter or digit; existing `PC01`–`PC14` IDs remain valid. Rollouts support up to 10,000 targets, select the canary first, then dispatch at most the configured batch size. A failed target at the threshold or a failed canary pauses the rollout. Offline workers remain pending until they reconnect or the deployment expires/cancels.
- `POST /v1/admin/workers/{id}/operations` uses the same deployment request, confirmation and durable one-target model as bulk operations; its worker selector must match `{id}`.
- `GET /v1/admin/deployments` lists recent rollouts. `GET /v1/admin/deployments/{id}` returns durable status and target progress, without exposing signed bearer envelopes.
- `POST /v1/admin/deployments/{id}/{cancel|resume}/confirm` creates a scoped confirmation. Then `POST /v1/admin/deployments/{id}/{cancel|resume}` with `{ "confirmation": "..." }` consumes it. Cancel prevents pending work and fences running targets; a running target stays reserved until its worker session ends or its signed operation expires. Resume is available for paused rollouts after the canary succeeded.

The same operation kinds use the signed `MODEL_OPERATION` worker frame: `INSTALL_MODEL`, `SWITCH_MODEL`, `UNLOAD_MODEL`, `DELETE_MODEL`, `RESTART_MODEL`, `DRAIN`, `RESUME`, `RESTART_AGENT`, `UPDATE_AGENT`, `GET_STATUS`, `EXECUTE_COMMAND`, `FETCH_PACKAGE`, and `SYNC_PACKAGE`. Worker `OP_PROGRESS` and `OP_RESULT` frames carry a durable per-operation sequence. The master rejects gaps, duplicate events are idempotently ignored, and stale sessions are fenced. Command and package results use bounded typed receipts; audit records exclude command output and source credentials. `UPDATE_AGENT` is a master-configured signed Windows release rollout; see the [Windows worker update and recovery notes](windows/README.md#master-controlled-in-place-worker-updates). See [download and sync stored models](stored-models.md) for package storage, custom paths, direct LAN transfer, and repeat download.

## Worker recovery and release verification

`RESTART_AGENT` asks the approved `9r` process to gracefully reinitialize the complete worker subsystem. It stops and drops the runtime, journal connection and single-instance lock, reloads the protected worker configuration and credential, and starts a fresh authenticated session. The SQLite operation journal persists a nonterminal restart intent before leaving the old subsystem, independent of any old-socket terminal receipt. Success is durably recorded only after the replacement subsystem exists and its fresh session completes authentication, registration, reconciliation and redispatch of the same signed operation. Redispatch preserves the master's current-session fence; the worker replays contiguous durable progress before the new terminal. Interruption before completion resumes the intent, while durable success prevents another completed reload on replay. Malformed replacement configuration or subsystem initialization failure records a durable failed result (`restart_reload_failed`) and returns an error; after the operator repairs startup configuration, redispatch replays that failure. Its result explicitly reports `restart_mode: "worker_subsystem"` and `os_process_restarted: false`; this is not an OS PID restart. OS crash recovery remains the installed service/cgroup responsibility.

The release verifier checks exact raw detached Ed25519 signatures and the signed release byte count/SHA-256. Invoke `9r worker verify-release --public-key PATH --manifest PATH --signature PATH --binary PATH` only through a previously trusted installed `9r` or other trusted preinstalled verifier. Never download a verifier and then use it to authorize itself. Signature verification failure, invalid manifest data or mismatched bytes returns an error.

## Acceptance boundaries

Local Linux tests exercise PostgreSQL migrations, signing, confirmation, dispatch/replay, local TLS artifact downloads, atomic filesystem operations, a fixture runtime, health rollback and worker-session restart. They do not prove Windows ACL/reparse behavior, DPAPI/service recovery, GPU offload, Windows atomic rename behavior, a production repository's range semantics, or a real multi-machine deployment. Those remain deployment acceptance checks on the target OS, service account, runtime/GPU driver and repository implementation.
