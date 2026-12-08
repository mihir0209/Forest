# Forest — 9Router Single-Binary Distributed AI Cluster Specification

> **Repository base:** `/devspace/Projects/Forest` (cloned from `origin` at `ea927989`)
> **Target architecture:** Single Rust binary (`9r`) acting as **Cloud Control Plane (Master)** on Render / Docker / VPS + Postgres, and **PC Worker Agent (Slave)** on 14 Windows 11 RTX 5090 PCs (and Linux/macOS), directly supervising `llama-server` and `ComfyUI` child processes and forwarding OpenAI/Anthropic/Gemini/Media traffic.
> **Non-goal:** No Cloudflare Workers runtime, no Vercel split frontend, and no Python worker/FastAPI rewrite — **both the master control plane and the slave worker run inside `9r`**, serving the embedded Next.js UI via `rust/app/src/embed.rs` (`rust/app/ui`).

---

## 1. Architectural Shift: What Already Exists in 9Router vs. What Must Be Built

### 1.1 Fundamental Paradigm Difference
Today's `9router` is an **inbound/pull HTTP gateway**: clients send requests to `/v1/*`, and `9r` picks a `providerNode` / `providerConnection` / `combo` and dials out over HTTP(S) to cloud providers or `localhost` (`ollama-local`, `vllm`, `llama-server`). That fails for 14 office/lab Windows 11 PCs behind NAT/firewalls with zero inbound ports allowed, unauthenticated `localhost` runtimes, no remote model deployment, no GPU/VRAM telemetry, and no persistent multi-attempt async media queue.

**Forest converts `9r` into a unified Master–Slave Cluster Engine:**
1. **Cloud Master (`9r` / `9r serve`):** Always-on web service on Render / Docker / manual cloud VPS backed by PostgreSQL (`DATABASE_URL`). Exposes HTTP/SSE OpenAI-compatible & cluster APIs, the embedded Next.js dashboard UI, optional Telegram admin webhook, and an **outbound-friendly TLS WebSocket hub (`WS /ws/v1/workers`)**.
2. **PC Slave (`9r worker`):** Compiled into the exact same `9r` binary (`9r-windows-x64.exe` on Windows 11, standard binary on Linux). Connects outbound over `wss://<master-host>/ws/v1/workers` (TCP 443, no inbound ports on PCs), decrypts its enrollment credential via Windows DPAPI, spawns/supervises loopback `llama-server.exe` and portable `ComfyUI` subprocesses directly, streams tokens/progress back over WSS, verifies Ed25519 signed model packages, and uploads generated images/video directly with server-minted short-lived scoped upload signatures.

### 1.2 Reusable 9Router Core vs. Forest Additions

| Capability | Already Present in Forest (`9router` `ea927989`) | Required Work for Forest Cluster |
|---|---|---|
| **Single binary & container** | `rust/app/Cargo.toml` (`9r` v0.6.0), `Dockerfile`, `Dockerfile.distroless` (<25 MB musl), `.github/workflows/release.yml` (`x86_64-pc-windows-msvc` -> `9r-windows-x64.exe`) | Add `"ws"` feature to `axum`, add `tokio-tungstenite` (`rustls-tls-webpki-roots`), Windows DPAPI bindings, `render.yaml`, and release migration step. Keep UPX optional/verified for Windows AV false-positives. |
| **PostgreSQL persistence** | `rust/app/src/db.rs` & `rust/app/src/db_pg.rs` (`tokio-postgres`, `tokio-postgres-rustls`, schema auto-DDL, additive migrations, write-behind + `LISTEN/NOTIFY`) | Add 17 cluster/RBAC/job/deployment/media tables + transactional row-level lease reservation (`SELECT ... FOR UPDATE SKIP LOCKED`), orphan session cleanup on master restart, and normalized relational queries beyond key/blob caching. |
| **Process supervision** | `rust/app/src/sidecars_api.rs` (spawns/stops loopback child processes like Headroom/MCP; Windows `%LOCALAPPDATA%` helpers) | Extract generic supervised runtime manager in `9r worker` to spawn/probe/drain/kill `llama-server.exe` (`127.0.0.1:<port>`) and portable `ComfyUI` (`127.0.0.1:8188`) with fixed templates, `nvidia-smi` telemetry, and GPU offload verification. |
| **Routing & slot protection** | `rust/app/src/combo_router.rs` + `circuit_breaker.rs` (`Capacity`, `Sticky`, `RoundRobin`, `Fallback`, `HedgedRacing`, `InFlightGuard`) | Evolve routing for worker-backed models keyed by `(workload, model_id, model_version)`: match runtime + GPU/VRAM + loaded vs installed weights + fairness/aging + atomic PostgreSQL `resource_leases` reservation; disable silent cross-model substitution on cluster models unless explicitly configured. |
| **API gateway & translators** | `rust/app/src/routes.rs`, `translator.rs`, `responses.rs`, `v1beta.rs`, `media/` (`embeddings.rs`, `images.rs`, `videos.rs`, `audio.rs`), `ratelimit.rs` | Keep all `/v1/chat/completions`, `/v1/messages`, `/v1/responses`, `/v1/images/generations`, `/v1/videos/generations`, `/v1/models` endpoints working cleanly by dispatching cluster-routed models into the job/WSS pipeline while keeping legacy upstream providers intact. Add `/ready`, `/v1/jobs*`, `/v1/admin/workers*`, `/v1/admin/deployments*`, `/v1/worker/media-upload`, `/ws/v1/workers`, `/telegram/webhook`. |
| **ComfyUI image/video** | `open-sse/handlers/imageProviders/comfyui.js` (placeholder only), `open-sse/providers/registry/comfyui.js` (`localhost:8188` stub), `rust/app/src/media/images.rs` (`Cloudflare`/`OpenAICompatible` only) | Implement real approved-workflow ComfyUI runner in `9r worker`: `POST /prompt`, local WebSocket progress stream, `GET /history/{prompt_id}`, output validation, VRAM limits, and signed media upload. |
| **Crypto, JWT & SSO** | `rust/app/src/sso_misc_api.rs` (OIDC, SAML, HMAC/RSA JWT), `ring = "0.17"`, `bcrypt = "0.19.3"`, `rust/app/src/auth.rs` | Use `ring::signature` (`Ed25519KeyPair` on master / dedicated signer, `UnparsedPublicKey(&ED25519)` on worker) + SHA-256 (`ring::digest`) for signed manifests & operations. Extend single-admin auth (`INITIAL_PASSWORD`) into multi-user `users` + `roles` RBAC, admin MFA gate, exact CORS allowlist, and per-user quotas. |
| **Local worker journal** | `rusqlite = { version = "0.32", features = ["bundled"] }` already linked in `Cargo.toml` | Use bundled SQLite inside `9r worker` for `%LOCALAPPDATA%\AI-Cluster\state\operations.sqlite` (idempotent command dedup, anti-replay, interrupted download resume metadata). |
| **Windows setup & boot** | `install.ps1` (downloads `9r-windows-x64.exe` into `%USERPROFILE%\.local\bin`), `rust/app/src/cli/service.rs` (`schtasks /Create /SC ONLOGON /TN 9Router`) | Add `deploy/windows/setup-worker.ps1` + `9r worker setup/install-service`: `%LOCALAPPDATA%\AI-Cluster` layout, DPAPI CurrentUser secret storage, and **at-startup (`ONSTART`) non-interactive Scheduled Task** ("Run whether user is logged on or not", restart on failure, no passwordless S4U assumption). |
| **Audit log** | `auditLog` table in `db_pg.rs` + `GET /api/admin/audit` in `routes.rs` | Expand audit events to cover worker enrollment, signed ops, deployments, RBAC changes, Telegram actions, and quota/media actions with structured `actor`, `target`, `action`, `outcome`, `correlation_id`. |
| **Frontend UI** | Embedded Next.js 16 dashboard built via `build.sh --rebuild-ui` into `rust/app/ui` and served by `embed.rs` | Add cluster UI pages & components inside `src/app/` (fleet overview, worker detail, model catalogue, canary deployment wizard, chat mixed text+media UI, job history, ops/audit log, user RBAC management) and rebuild `rust/app/ui`. |

---

## 2. Deployment Target & Master Runtime Architecture (Render / VPS / Docker)

**No Cloudflare Workers.** All cloud responsibilities run cleanly in a single **`9r`** process (or container from `Dockerfile.distroless` / `Dockerfile`) deployed on Render Web Service (paid always-on plan, initially `--workers 1` / single instance), Railway/Fly/VPS, or Docker Compose alongside managed PostgreSQL.

### 2.1 Master CLI & Process Model
- Keep `9r` / `9r run` backwards-compatible as gateway/master mode. Add explicit subcommand `9r serve` (alias) and `9r worker ...` (`rust/app/src/cli/mod.rs`).
- On startup in Postgres mode (`DATABASE_URL` or `POSTGRES_URL` present):
  1. Connect to Postgres (`tokio-postgres` + `rustls`), run schema DDL & versioned migrations.
  2. **Orphan Recovery:** Mark any stale `worker_sessions` as `disconnected`, expire stale `resource_leases`, transition abandoned `RESERVED`/`RUNNING` attempts past deadline to `INTERRUPTED` or re-queue within retry budget before accepting worker traffic.
  3. Serve embedded Next.js UI + REST/SSE/WSS gateway on `0.0.0.0:$PORT` (Render injects `PORT`).
  4. Spawn background scheduler/reconciler loop + SSE/notification broadcaster + `LISTEN/NOTIFY` listener + optional Telegram poller/webhook handler.
- **Health vs. Readiness:**
  - `GET /health` (`/api/health`): fast process liveness (`200 {"ok":true}`, zero secrets or sensitive topology).
  - `GET /ready`: executes lightweight Postgres `SELECT 1` + checks scheduler loop state (`200` when ready, `503` while booting or DB unreachable) for Render/k8s readiness probes.

### 2.2 Render & Environment Configuration
Create `render.yaml` and document manual Docker/VPS env vars:
- `HOST=0.0.0.0`, `PORT` (Render-supplied or `20127`), `DATA_DIR=/app/data`
- `DATABASE_URL` (private managed Postgres connection string; TLS verified via `webpki-roots` when remote)
- `INITIAL_PASSWORD` / OIDC (`AUTH_ISSUER`, `AUTH_AUDIENCE`, etc.) + `JWT_SECRET` + `ADMIN_API_TOKEN`
- `ALLOWED_ORIGINS` (strict CORS origin allowlist for browser/SSE requests; no wildcard with credentials)
- `WORKER_SIGNING_PRIVATE_KEY` (Ed25519 PKCS#8 PEM/base64 stored server-only; paired with `deployment-public.pem` distributed to workers; support dedicated signing-service hook if private key stays offline)
- `MODEL_REPO_BASE_URL` & signing/presign credentials (private approved HTTPS model artifact repository — separate from generated media)
- `MEDIA_STORAGE_BACKEND` (`cloudinary` or `s3`/`r2`) + `CLOUDINARY_CLOUD_NAME`, `CLOUDINARY_API_KEY`, `CLOUDINARY_API_SECRET` (secrets strictly master-side; never sent to workers or browser)
- `TELEGRAM_BOT_TOKEN`, `TELEGRAM_WEBHOOK_SECRET`, `TELEGRAM_ADMIN_IDS` (optional)

---

## 3. Dual-Mode Single Binary (`9r worker`) & Windows 11 Execution Plan

On Windows 11 (14x RTX 5090 32 GB VRAM, 64 GB RAM, standard user account, same LAN), **`9r.exe` IS the worker agent** — Python is **not** required for the agent itself (Python is only needed inside portable `runtimes/ComfyUI/` if ComfyUI image/video workflows are used).

### 3.1 Worker Directory Layout (Configurable Root)
Default: `%LOCALAPPDATA%\AI-Cluster` (or dedicated writable data drive configured via `--root` / config; never `Program Files`, system folders, or another user's profile; spaces/ASCII safe, rejecting `[%"\r\n]`):
```text
%LOCALAPPDATA%\AI-Cluster\
  bin\9r.exe                       # verified 9r binary
  config\worker.json               # worker_id, control_url (wss://...), roots, heartbeat_secs, runtime templates
  config\worker.token              # Windows DPAPI CurrentUser ciphertext of enrollment token (ACL restricted to worker user)
  config\deployment-public.pem     # pinned Ed25519 verifying key for manifests & signed operations
  runtimes\llama.cpp\              # pinned approved CUDA llama-server.exe + CUDA/cuBLAS DLLs (+ optional llama-rpc-server)
  runtimes\ComfyUI\                # pinned portable ComfyUI Windows build + extra_model_paths.yaml + approved workflow templates
  models\<model-id>\<version>\     # immutable SHA-256 verified weights (GGUF / safetensors)
  staging\<deployment-id>\         # partial resumable downloads before hash verification & atomic rename
  state\active-models.json         # atomic pointer written via temp-file + replace
  state\operations.sqlite          # rusqlite local command deduplication, replay guard, download checkpoints
  outputs\<job-id>\<attempt-id>\   # temporary generated media; deleted only after verified remote upload
  logs\                            # rotating size-bounded redacted logs (agent, launcher, llama-server, ComfyUI)
  start-worker.cmd                 # deterministic wrapper logging early failures to logs\startup.log
```

### 3.2 Native Process Supervision Inside `9r` (`rust/app/src/worker/runtime.rs`)
Build directly on the child-process management pattern in `rust/app/src/sidecars_api.rs` and `rust/app/src/cli/daemon.rs`:
1. **`llama-server` Supervisor:**
   - Spawns *only* approved pinned binaries from `runtimes/llama.cpp/llama-server.exe` with strict fixed argument templates (no user/remote CLI flag injection), binding exclusively to loopback `127.0.0.1:<assigned_port>`:
     - Example verified args: `-m <verified_gguf> --host 127.0.0.1 --port <port> -ngl 99 -c <max_ctx> --parallel 1`
   - **Readiness & GPU Offload Gate:** Polls `/health` and `/v1/models`, checks `nvidia-smi` memory delta / stderr offload lines (`offloaded X/Y layers to GPU`) so a silent CPU fallback is marked unhealthy/rejected instead of silently crawling on CPU.
   - **Forwarding & Streaming:** Reads `/v1/chat/completions` (SSE) from loopback `127.0.0.1:<port>`, batches tokens (`TOKEN_BATCH`, e.g., every 20–50 ms or N tokens) over WSS to master, and enforces `max_tokens`, request deadline, and immediate abort + child request cancellation on `JOB_CANCEL`.
   - **Windows Job Object / Process Group:** Assign all spawned `llama-server.exe` / `ComfyUI` processes to a Windows Job Object (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`, or Unix process group) so worker crash/restart never orphans a 20 GB VRAM child process.
2. **ComfyUI Supervisor:**
   - Launches portable `ComfyUI\python_embeded\python.exe` with `ComfyUI\main.py --listen 127.0.0.1 --port 8188 --preview-method none` (configured via approved `extra_model_paths.yaml`; never install unapproved custom nodes or download unverified pickled/arbitrary checkpoints).
   - Replaces the current placeholder `comfyui.js`: `9r worker` loads a repo-pinned/approved workflow template JSON, injects sanitized prompt/seed/steps/dimensions/checkpoint parameters, `POST /prompt` -> listens on `ws://127.0.0.1:8188/ws?clientId=...` for progress % -> fetches generated artifacts via `/history/{id}` + `/view` into `outputs/<job_id>/<attempt_id>/`, validates magic bytes/extension/size, and streams upload.
3. **NVIDIA Hardware Telemetry (`rust/app/src/worker/telemetry.rs`):**
   - Runs `nvidia-smi --query-gpu=name,driver_version,memory.total,memory.used,memory.free,utilization.gpu,temperature.gpu --format=csv,noheader,nounits` (bounded timeout, non-blocking Tokio `Command`) + disk free space (`GetDiskFreeSpaceExW` on Windows / `statvfs` on Unix) + system RAM.
   - Real readiness combines: WebSocket session active + target runtime loopback `/health` green + GPU memory check + no active disk/OOM fault.

### 3.3 Windows Setup, DPAPI & Non-Interactive Boot Persistence
- **DPAPI in Rust (`9r worker enroll` / runtime loader):** Call Windows `CryptProtectData` and `CryptUnprotectData` (`CRYPTPROTECT_UI_FORBIDDEN`, `DataProtectionScope::CurrentUser`, empty/optional entropy) via lightweight `extern "system"` Win32 FFI (`crypt32.dll`, `kernel32.dll` `LocalFree`) gated behind `#[cfg(windows)]`. Zeroize plaintext buffers after encrypting/authenticating.
- **`deploy/windows/setup-worker.ps1`:**
  - Validates `$WorkerId` (`^PC(0[1-9]|1[0-4])$`), `wss://` URL (no embedded userinfo/query), safe root path, and `nvidia-smi` success.
  - Verifies signature/SHA-256 of the downloaded `9r-windows-x64.exe` release bundle against pinned `deployment-public.pem` *before* trusting it.
  - Creates `%LOCALAPPDATA%\AI-Cluster` tree, runs `9r.exe worker init --worker-id ... --control-url ... --root ...` (which reads secure enrollment token via masked prompt / stdin once, encrypts with DPAPI into `config\worker.token`, creates single-instance mutex test and verifies roundtrip decrypt).
  - Writes `start-worker.cmd` (`"%~dp0bin\9r.exe" worker run --config "%Root%\config\worker.json" >> "%Root%\logs\startup.log" 2>&1`).
- **Upgrade `rust/app/src/cli/service.rs` & Task Scheduler Acceptance Gate:**
  - Existing `service.rs` creates `/SC ONLOGON`. Add `9r worker install-service` creating task `AI-Cluster-<WorkerId>`:
    - Trigger: **At startup** (`/SC ONSTART`, 30–60s delay).
    - Security context: **Run whether user is logged on or not** under the authorized standard service/user account (password prompted interactively at setup only if permitted by local policy; never stored in repo scripts; explicitly do *not* silently fall back to passwordless S4U since S4U often blocks DPAPI/network egress).
    - Highest privileges unchecked (standard user), Restart on failure, ExecutionTimeLimit disabled, MultipleInstances = IgnoreNew (complemented by named OS mutex inside `9r worker`).
  - If Group Policy denies `/SC ONSTART` or CUDA/network fails pre-login, report a clear preflight failure requiring one-time IT task/service creation (per Section 4/13 of the spec).

---

## 4. Worker Connection Lifecycle & Protocol (`WSS /ws/v1/workers`)

Implement native Axum WebSocket server (`axum::extract::ws`) on Master and `tokio-tungstenite` (`rustls-tls-webpki-roots`, strict TLS hostname & cert validation) on `9r worker`:
- **Connect & Auth:**
  - Worker connects to `wss://<master-host>/ws/v1/workers`.
  - Auth token sent via `Authorization: Bearer <token>` header or first `AUTH` message (never URL query parameter!).
  - Master verifies `worker_id` + constant-time hash comparison (`bcrypt`/`argon2`/SHA-256-HMAC) against `worker_credentials` in Postgres.
  - Master responds `AUTH_OK` (`session_id`, `server_time`, `heartbeat_interval_secs`, server protocol version).
- **Registration & Session Fencing:**
  - Worker sends `REGISTER` with `session_id`, `agent_version`, `runtime_versions` (`llama.cpp`, `ComfyUI`), `gpu` metrics, `free_disk_bytes`, `installed_models`, `loaded_models`, `active_attempts`, optional `lan_group_id`.
  - Master **fences** any prior `session_id` for that `worker_id` (`status = 'fenced'`) and rejects any late frames from stale sessions.
- **Heartbeat & Readiness:**
  - Every `5s` (`HEARTBEAT`), independent of active jobs, carrying live VRAM/GPU%, runtime health states, loaded model pointer, free disk, active job progress summary.
  - Master marks worker `stale`/`offline` after `20s` missed heartbeats; TCP/WSS close marks `disconnected` immediately and triggers attempt reconciliation / bounded retry.
- **Reconnect & Backoff:**
  - Full-jitter exponential backoff `1s -> 60s` on disconnect; upon reconnect, send `REGISTER` including `active_attempts` and local SQLite op journal state, then process `RECONCILE` from Master so in-flight/orphaned attempts resolve cleanly without duplicate execution.
- **Exact v1 Message Envelope Types:**
  - Envelope: `{ "v": 1, "type": "...", "session_id": "...", "ts": "...", ... }`
  - **Worker -> Master:** `AUTH`, `REGISTER`, `HEARTBEAT`, `JOB_ACCEPT`, `JOB_REJECT`, `TOKEN_BATCH`, `JOB_PROGRESS`, `JOB_COMPLETE`, `JOB_FAILED`, `OP_PROGRESS`, `OP_RESULT`
  - **Master -> Worker:** `AUTH_OK`, `JOB_ASSIGN`, `JOB_CANCEL`, `LEASE_RENEW`, `MODEL_OPERATION`, `DRAIN`, `RESUME`, `RECONCILE`
  - Bounded frame/payload sizes, monotonic `seq` per attempt/operation, never stream raw model binaries or final image/video blobs over WSS.

---

## 5. PostgreSQL Schema, Job Scheduler & Lease State Machine

### 5.1 New Postgres Tables in `rust/app/src/db_pg.rs` (Additive Migration `SCHEMA_VERSION >= 5`)
Keep existing 9Router tables (`providerNodes`, `combos`, `apiKeys`, `usageHistory`, `requestDetails`, `auditLog`, etc.) and add normalized tables (with foreign keys, composite unique constraints, indexes on queue/status/deadline/event_seq, and hashed credentials):
1. `users` (`id`, `email`, `display_name`, `password_hash`, `oidc_sub`, `status`, `mfa_enabled`, `mfa_secret_enc`, `quota_policy_json`, `created_at`)
2. `roles` (`id`, `name` [`admin`, `operator`, `user`], `permissions_json`) & user-role mapping
3. `workers` (`id` e.g. `PC01`, `hostname`, `os_info`, `gpu_model`, `vram_total_mb`, `vram_free_mb`, `disk_free_bytes`, `status`, `drained`, `lan_group_id`, `capabilities_json`, `last_heartbeat_at`, `active_session_id`, `updated_at`)
4. `worker_credentials` (`id`, `worker_id`, `token_hash`, `token_prefix`, `revoked_at`, `created_at`, `last_used_at`)
5. `worker_sessions` (`session_id`, `worker_id`, `connected_at`, `disconnected_at`, `status` [`active`, `fenced`, `disconnected`], `remote_addr`, `agent_version`)
6. `model_versions` (`id`, `model_id`, `version`, `workload` [`text`, `image`, `video`, `embedding`], `runtime` [`llama.cpp`, `comfyui`], `manifest_json`, `manifest_sha256`, `signature_b64`, `min_vram_mb`, `min_disk_bytes`, `runtime_version`, `deprecated`, `created_at`)
7. `worker_models` (`worker_id`, `model_id`, `version`, `state` [`staged`, `installed`, `active`, `failed`, `deleting`], `is_loaded`, `disk_bytes`, `verified_at`, `last_error`)
8. `jobs` (`id`, `user_id`, `api_key_id`, `idempotency_key`, `workload`, `model_id`, `model_version`, `status` [`QUEUED`, `RESERVED`, `RUNNING`, `SUCCEEDED`, `FAILED`, `CANCELLED`, `INTERRUPTED`], `request_json`, `result_json`, `error_json`, `priority`, `deadline_at`, `created_at`, `started_at`, `completed_at`) — unique index on `(user_id, idempotency_key)` where non-null
9. `job_attempts` (`attempt_id`, `job_id`, `attempt_no`, `worker_id`, `session_id`, `status`, `seq_high_water`, `started_at`, `ended_at`, `error_reason`)
10. `resource_leases` (`lease_id`, `worker_id`, `attempt_id`, `slots_reserved`, `vram_mb_reserved`, `expires_at`, `released_at`)
11. `job_events` (`id` identity/seq, `job_id`, `attempt_id`, `seq`, `event_type` [`status`, `token`, `progress`, `reset`, `complete`, `error`], `payload_json`, `created_at`) — indexed for `Last-Event-ID` SSE resume
12. `deployments` (`id`, `parent_op_id`, `action`, `model_id`, `version`, `target_selector_json`, `canary_worker_id`, `batch_size`, `status`, `created_by`, `created_at`)
13. `deployment_targets` (`id`, `deployment_id`, `worker_id`, `operation_id`, `status`, `bytes_downloaded`, `total_bytes`, `error_message`, `updated_at`)
14. `operation_events` (`id`, `operation_id`, `worker_id`, `seq`, `stage`, `payload_json`, `created_at`)
15. `media_assets` (`id`, `job_id`, `worker_id`, `user_id`, `workload`, `provider` [`cloudinary`, `s3`], `public_id`, `resource_type`, `format`, `bytes`, `width`, `height`, `duration_secs`, `delivery_meta_json`, `expires_at`, `created_at`)
16. `telegram_admins` (`telegram_user_id`, `user_id`, `username`, `active`, `last_update_id`, `created_at`) + `telegram_nonces` for two-step confirmation buttons
17. `outbox` (`id`, `topic`, `payload_json`, `dispatched_at`, `attempts`, `created_at`) — reliable transactional outbox / alerting

*(Existing `auditLog` table in `db_pg.rs` updated/indexed or accompanied by structured `audit_log` view/columns for `actor_user_id`, `target`, `action`, `outcome`, `correlation_id`.)*

### 5.2 Model-Aware Scheduler & Atomic Leases (`rust/app/src/cluster/scheduler.rs`)
- **Eligibility Filtering:** Online + healthy `HEARTBEAT < 20s` + `!drained` + matching `runtime` + sufficient `disk_free_bytes` & `vram_free_mb` + active lease count `< max_active_jobs` (default `1` GPU generation per PC unless model profile overrides) + approved `model_version` (`loaded` preferred over `installed`; auto-switch permitted only within policy/cooldown and **no silent substitution to a different model**).
- **Ranking:** Predicted completion time = estimated queue delay + cold model swap cost (if unloaded) + runtime throughput heuristic + fairness/aging across users + preserve minimum text capacity when possible.
- **Transactional Slot Reservation:** Single SQL transaction locks candidate worker row / active leases (`SELECT ... FOR UPDATE SKIP LOCKED`), inserts `job_attempts` + `resource_leases` + transitions `jobs.status = 'RESERVED'`, commits, and dispatches `JOB_ASSIGN` over active `worker_sessions`.
- **Retry, Cancellation & Fencing:**
  - Lease expiry (missing `LEASE_RENEW`) or sudden worker disconnect fences `attempt_id`, emits explicit `reset` SSE event if partial tokens already streamed, and retries up to bounded max attempts if before `deadline_at`.
  - `POST /v1/jobs/{id}/cancel` transitions job/attempt to cancelling, dispatches `JOB_CANCEL`, and releases slot only after worker confirmation or safe lease expiry.
- **OpenAI API Compatibility Bridge:**
  - When a caller hits `POST /v1/chat/completions`, `/v1/messages`, `/v1/responses`, `/v1/images/generations`, or `/v1/videos/generations` targeting a cluster-managed model, `routes.rs` submits/awaits a job in the scheduler internally (streaming SSE `job_events` directly as OpenAI SSE chunks, or returning async job ID for videos/non-streaming), while legacy external upstream providers continue through existing `combo_router` / `translator`.

---

## 6. Signed Model Lifecycle & Canary Bulk Rollouts

### 6.1 Ed25519 Manifests & Envelopes (`ring::signature`)
- **Canonical Signing:**
  - Model manifest (`model_versions`): canonical sorted JSON binding `model_id`, `version`, `workload`, `runtime`, `files[]` (`path`, `bytes`, `sha256`, `source_id`), `min_vram_mb`, `min_disk_bytes`, `runtime_version`, plus Ed25519 signature (`signature_b64`).
  - Operation envelope (`MODEL_OPERATION`): binds `operation_id`, `target_worker_id`, `action` (`INSTALL_MODEL`, `SWITCH_MODEL`, `UNLOAD_MODEL`, `DELETE_MODEL`, `RESTART_MODEL`, `DRAIN`, `RESUME`, `RESTART_AGENT`, `GET_STATUS`), `manifest_sha256`, `issued_at`, `expires_at`, `nonce`.
- **Worker Verification Rules:**
  - Verify Ed25519 signature against pinned `config/deployment-public.pem` *before* downloading or mutating runtime state.
  - Persist `operation_id` + `nonce` in `state/operations.sqlite` to block replays across reconnects/restarts.
  - Validate relative file paths strictly: reject `..`, drive letters, UNC paths, symlinks/Windows reparse points escaping `models/` or `staging/`, archives with unsafe entries, or unapproved executable/pickle scripts unless explicitly permitted by runtime profile.
  - Download **only** via short-lived HTTPS pre-authorized URLs pointing to pinned allowlisted artifact repository domains (no redirects to arbitrary hosts, no URLs sourced from chat/Telegram, range-resume inside `staging/<deployment-id>/` with bandwidth cap and re-verification on resume), verify byte length + SHA-256, atomically rename into `models/<id>/<ver>/`, update `state/active-models.json` atomically, and keep previous version for automatic rollback on `SWITCH_MODEL` health failure.

### 6.2 Canary Bulk Deployment Orchestrator
- Admin triggers bulk deployment targeting 1 PC, selected group, or all 14 PCs.
- Master creates 1 parent `deployments` record + 14 `deployment_targets`:
  1. Canary target (`PC01` by default) executes first and must verify install + optional smoke health probe.
  2. Subsequent waves run in bounded batches (default `batch_size = 2` concurrent downloads to protect shared LAN WAN uplink), pausing automatically on failure threshold.
  3. Offline PCs retain pending desired target state in Postgres and reconcile on reconnect until expiry or admin cancellation.

---

## 7. Signed Media Pipeline (Image & Video Outputs)

- Worker produces generated artifact under `outputs/<job_id>/<attempt_id>/`, validates MIME/magic bytes and size limits, and computes SHA-256.
- Worker calls Master (`POST /v1/worker/media-upload`) authenticated with its worker session token + `job_id` + `attempt_id` + `sha256` + `bytes` + `resource_type` (`image` / `video`).
- Master verifies job ownership + active attempt (never sends `CLOUDINARY_API_SECRET` or S3 root keys to worker!), mints a scoped upload signature & unique server-assigned `public_id` / presigned PUT target, and returns it to the worker.
- Worker uploads directly from PC to Cloudinary (chunked upload supported for video) or S3/R2 HTTPS endpoint with bounded retry, returns upload receipt to Master -> Master verifies signature/ownership, inserts `media_assets`, deletes worker temp file *after* durable confirmation, and returns short-lived **signed authenticated delivery URL** to authorized users (`media_assets` permission check).

---

## 8. APIs, RBAC, Embedded UI & Telegram Admin

### 8.1 Cluster & Gateway Endpoints (`rust/app/src/routes.rs`)
- `GET /health`, `GET /ready`
- `POST /v1/jobs` (auth + idempotency key + per-user quota check)
- `GET /v1/jobs/{id}` (owner or admin)
- `GET /v1/jobs/{id}/events` (SSE with `Last-Event-ID` replay + live Postgres/broadcast tail)
- `POST /v1/jobs/{id}/cancel`
- `GET /v1/models` (approved cluster models + availability across online fleet + configured external providers)
- `GET /v1/admin/workers`, `GET /v1/admin/workers/{id}`, `POST /v1/admin/workers/enroll` (creates single-use token), `POST /v1/admin/workers/{id}/revoke`
- `POST /v1/admin/workers/{id}/operations` (admin + MFA/nonce confirmation for destructive actions)
- `POST /v1/admin/deployments`, `GET /v1/admin/deployments/{id}`
- `POST /v1/worker/media-upload` (worker-scoped)
- `WS /ws/v1/workers`
- `POST /telegram/webhook`
- Expand existing `/api/admin/audit` + `/api/admin/users` (RBAC CRUD, quotas, MFA).

### 8.2 Embedded Next.js Dashboard (`src/app/` -> `rust/app/ui`)
Keep the UI embedded in `9r` via `build.sh --rebuild-ui`:
- Upgrade auth flows (`sso_misc_api.rs` + login page): enforce RBAC roles (`admin`, `operator`, `user`), admin MFA verification, per-user quotas (RPM/TPM/daily jobs/concurrent jobs/media bytes), max context/output caps, and strict CORS + CSRF protection on cookie sessions.
- Add/upgrade dashboard views:
  1. **Chat Playground:** Cluster model selector, inline streaming tokens, interrupted-attempt reset indicator, inline signed image/video rendering.
  2. **Fleet Overview & Worker Detail (`PC01`–`PC14`):** Online/stale/drained badge, RTX 5090 VRAM used/total, GPU temp/util, active job/lease, disk free, loaded/installed model inventory, drain/resume/restart agent controls.
  3. **Model Catalogue & Canary Deployment Wizard:** Register signed manifest/versions, pick target (`PC01` / tag group / all 14 with canary + batch concurrency), watch live progress bars & errors.
  4. **Job History & Audit Log:** Inspect queues, attempt timelines, latencies (`queue_ms`, `load_ms`, `ttft_ms`, `tps`), failures, and RBAC/Telegram audit events.

### 8.3 Telegram Bot Administration
- `POST /telegram/webhook` checks constant-time `X-Telegram-Bot-Api-Secret-Token`, numeric `telegram_admins` allowlist, private-chat-only policy, and deduplicates `update_id`.
- Commands: `/status`, `/nodes`, `/node PC01`, `/models`, `/jobs`, `/deploy PC01 <model> <ver>`, `/deploy all <model> <ver>`, `/switch PC01 <model> <ver>`, `/delete PC01 <model> <ver>`, `/drain PC01`, `/resume PC01`, `/restart PC01`.
- Mutating commands execute through the exact same RBAC/signing service layer as REST admin APIs; destructive/fleet-wide commands render inline confirmation callback buttons backed by short-lived DB nonces (`telegram_nonces`) and write full audit entries. Alerting task pushes offline-worker, failed-deployment, and disk/GPU errors via `outbox`.

---

## 9. Phased Implementation Plan & Mandatory Acceptance Gates

1. **Phase 0 — Windows Target Verification & Preflight:** Confirm IT authorization, RTX 5090 driver / `nvidia-smi`, outbound `443` WSS reachability, target model format (GGUF vs ComfyUI vs custom), `%LOCALAPPDATA%\AI-Cluster` write ACLs, and pre-login Scheduled Task feasibility.
2. **Phase 1 — Master Core, Postgres Cluster Schema & `PC01` End-to-End Text:**
   - Add Postgres tables + `/ready` + `/v1/jobs*` + `/ws/v1/workers` in `9r`.
   - Implement `9r worker` + `llama-server.exe` supervisor + `nvidia-smi` telemetry + DPAPI token store.
   - Verify 1 text prompt routed end-to-end Browser -> `9r` Master -> `PC01` -> `llama-server.exe` -> SSE tokens back.
3. **Phase 2 — No-Login Boot & Crash/Restart Recovery:**
   - Configure `AI-Cluster-PC01` Scheduled Task (`ONSTART`, run logged-out, password-backed standard account if policy allows), reboot to Windows sign-in screen, verify registration, DPAPI decrypt, GPU offload inference (not CPU fallback), and reconnect after Master container restart.
4. **Phase 3 — Multi-PC Scheduling, Fencing & Cancellation (`PC01` + `PC02`):**
   - Concurrent distinct models across PCs, transactional `resource_leases`, `JOB_CANCEL` slot cleanup, `Last-Event-ID` SSE reconnect, and stale session/attempt fencing.
5. **Phase 4 — Signed Model Lifecycle & Canary Deployments:**
   - Ed25519 manifest/command signing & worker verification, path traversal & replay rejection, `staging/` resume + SHA-256 + atomic `active-models.json` switch + rollback, offline desired-state reconciliation, and canary `PC01` -> batch rollout.
6. **Phase 5 — ComfyUI Image/Video & Signed Media Delivery:**
   - Real `ComfyUI` workflow submission/WS progress/output harvesting inside `9r worker`, Master-minted Cloudinary/S3 upload auth (`POST /v1/worker/media-upload`), private signed delivery URLs, and mixed text+media UI rendering.
7. **Phase 6 — Full Embedded Dashboard, Multi-User RBAC, Quotas & Telegram Bot:**
   - RBAC (`admin`, `operator`, `user`), admin MFA, per-user quotas, complete cluster UI pages compiled into `rust/app/ui`, Telegram webhook + nonce confirmations + alert outbox, Render blueprint (`render.yaml` / `Dockerfile.distroless`).
8. **Phase 7 — Fleet Rollout (`PC03`–`PC14`) & Resilience/Security Drills:**
   - Batch rollout + synthetic fault suite testing invalid worker token, forged Ed25519 signature, replayed command ID, path traversal, corrupt weight hash, disk full, GPU OOM, runtime crash, offline worker, Render restart recovery, interrupted media upload, unauthorized Telegram ID, and cancellation under load. Collect latency (`queue_ms`, `load_ms`, `ttft_ms`, `tps`, media latency), GPU utilization, and redacted log correlation IDs.
9. **Phase 8 — Opt-In LAN Distributed Inference (`llama-rpc`):**
   - Disabled by default; strict fixed group reservation + temporary inference leader, authenticated/firewalled LAN RPC endpoints only (no tensor bytes through Render), 1/2/4-node benchmarks validating actual speedup vs network bottleneck before enabling any >32 GB model profile.
