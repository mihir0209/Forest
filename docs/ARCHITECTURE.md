# Forest architecture

Forest has one authoritative master and any number of independently enrolled workers within deployment limits. The production master is the Rust `9r serve` process with an embedded Next.js dashboard. Workers run the same native binary as `9r worker run`. The executable and some internal/file names remain inherited from 9Router for compatibility.

The [operator index](README.md) documents current flows. [FOREST_CLUSTER_SPEC.md](../FOREST_CLUSTER_SPEC.md) describes target requirements; plans and dated reports are not current deployment proof.

## Components and trust

```mermaid
flowchart LR
    Browser[Dashboard browser] -->|HTTPS session and CSRF| Master[Forest master: 9r serve]
    Client[AI client] -->|HTTPS API key| Master
    Telegram[Telegram Bot API] -->|Secret-protected webhook| Master
    Master <--> PG[(PostgreSQL)]
    Worker[Native worker: 9r worker run] -->|Outbound verified WSS| Master
    Worker --> Journal[(Private SQLite journal)]
    Worker --> Native[Loopback llama-server or ComfyUI]
    Worker --> Endpoint[Approved loopback or HTTPS API]
    Worker --> Files[Approved model storage]
    Worker -->|Private TLS model copy| Peer[Peer worker]
    Worker -->|Scoped verified upload| Store[Private S3 or R2]
    Master -->|Grant and receipt verification| Store
    Master --> Provider[Existing gateway providers]
```

| Component | Owns |
| --- | --- |
| Master | Accounts/roles, cluster catalog, enrollment, current sessions, jobs/attempts/leases/events, signed rollouts, package recipes/location receipts, media authorization, Telegram/audit/outbox |
| Worker owner | OS account, approved executable/credential paths, runtime/profile pins, command policy, allowed storage roots, local networking |
| Worker process | WSS reconnect, truthful telemetry, contained process trees, runtime probes, one inference attempt, durable operation deduplication, artifact verification/transfers |
| Engine/provider | Actual model implementation, supported API/workflow and computation |
| PostgreSQL | Durable master authority and transactional concurrency/fencing |
| Worker SQLite/files | Local durable observations/receipts, activation state, protected credentials, verified model bytes |

The browser never supplies the deployment private key, a remote arbitrary executable, a new worker filesystem root or object-storage root credentials. Signed operations bind approved intent; worker-local policy still limits it. An intentionally approved shell profile grants the worker account's execution authority and is not a sandbox.

## Deployment boundary

Run one master with PostgreSQL on Render, a VPS or Docker. It owns a database advisory lock and recovers stale sessions/leases/interrupted jobs before `/ready`. This revision does not offer active-active masters. PostgreSQL TLS uses certificate/hostname verification for remote hosts.

The dashboard is compiled from `src/` and embedded into `rust/app/ui/` at build time. Production routes are implemented by Rust. It does not require a separate Node backend, Vercel frontend, Cloudflare Worker, Python worker agent, or historical `db.json` database. SQLite-only gateway mode remains separate from the distributed cluster.

Each worker makes an outbound WSS connection to a stable master DNS name. NAT/CGNAT needs no inbound worker port for control/inference. Direct model sync is an optional private worker-to-worker TLS connection and needs LAN/VPN reachability; WSS is not a WAN file relay or hole-punching layer.

## Enrollment and session flow

1. An authorized administrator creates a short-lived one-use enrollment token for a unique worker ID.
2. The worker is initialized under its intended private standard OS account and receives the independently trusted public deployment key.
3. WSS `AUTH` exchanges the enrollment token for a protected reconnect credential and returns `AUTH_OK`.
4. `REGISTER` advertises verified identities, capabilities and raw telemetry; five-second heartbeats keep the session current.
5. A new session fences stale frames. Twenty seconds without the required liveness makes a session stale.
6. `RECONCILE` and the worker journal recover operation observations; interrupted inference is not resumed as live engine state.

Windows uses DPAPI CurrentUser and a kill-on-close Job Object. Linux requires an external service cgroup for cleanup after SIGKILL. The worker can connect empty; it does not advertise synthetic VRAM, model availability or successful inference.

## Inference and exact-model scheduling

```mermaid
sequenceDiagram
    participant Client
    participant Master
    participant PG as PostgreSQL
    participant Worker
    participant Engine
    Client->>Master: Exact cluster model request
    Master->>PG: Admit durable job and quotas
    Master->>PG: SKIP LOCKED reservation and resource lease
    Master->>Worker: JOB_ASSIGN with attempt/session/lease
    Worker->>Master: JOB_ACCEPT or JOB_REJECT after local eligibility checks
    Worker->>Engine: Verify/warm exact approved model for accepted work
    Engine-->>Worker: SSE/output/progress
    Worker-->>Master: TOKEN_BATCH or JOB_PROGRESS
    Master->>PG: Durable ordered events
    Master-->>Client: Compatible response or resumable events
    Worker-->>Master: JOB_COMPLETE or JOB_FAILED
    Master->>PG: Validate fence/result and settle attempt/lease
```

The master prefers verified loaded weights of the requested model, then compatible cold capacity, using transactional `SELECT ... FOR UPDATE SKIP LOCKED` and lease accounting. It never silently substitutes another cluster model. Existing provider routing, rate limits, concurrency guards and translators remain in the gateway path.

A native worker runs one attempt and one loaded native identity at a time. llama.cpp requires pinned GGUF/runtime plus loopback health, exact model discovery and positive GPU offload/VRAM evidence. ComfyUI requires a complete pinned runtime, installed checkpoint, approved API workflow and real CUDA/warmup/output evidence. Other/CPU engines use locally approved OpenAI-compatible profiles with a separate non-GPU endpoint resource class.

A storage recipe, signed Forest catalog entry and engine's loaded/model-search identity are separate. Downloading a repository does not convert its format, create a workflow or import it into an arbitrary framework's catalog. [Models](models.md) explains registration, paths and activation.

## Lifecycle, downloads and output

An admin verifies MFA, reviews an exact operation, then obtains a short-lived one-use confirmation. The master creates canary/batched signed operations, and workers independently verify the signature, target/session, expiry, local approval and artifact bytes. Immutable versions install atomically; activation is separate. Receipts/progress are durable and replay-safe within their stated side-effect limits.

Stored package recipes support approved HTTPS/Hugging Face sources, custom local storage aliases, repeat provider downloads and verified direct LAN copies. Workers record final paths both locally and in master receipts. Native runtime storage remains under the chosen worker root.

Media never travels as base64 blobs on the control WebSocket. The master issues scoped presigned private S3/R2 uploads, independently verifies bytes/hash/type, records owner-scoped assets and authorizes temporary delivery. Telegram uses persisted numeric account bindings and a durable outbox; setting a bot token does not register a webhook or grant users access.

## Source map

| Concern | Owning source |
| --- | --- |
| Router, gateway limits and provider routing | `rust/app/src/routes.rs`, `combo_router.rs`, `ratelimit.rs`, translators/media modules |
| Database/migrations/cache notifications | `rust/app/src/db.rs`, `db_pg.rs`, `cluster/schema.rs` |
| Cluster ownership, scheduling and sessions | `rust/app/src/cluster/` |
| Signing, deployments, packages, security, media, Telegram | Corresponding modules under `rust/app/src/cluster/` |
| Worker config, secrets, journal, process/runtime, endpoints and transfers | `rust/app/src/worker/` |
| CLI/services and existing sidecar supervision | `rust/app/src/cli/`, `sidecars_api.rs` |
| Dashboard source/embedding | `src/app/cluster/`, shared dashboard components, `scripts/build-embedded-ui.mjs`, `rust/app/src/embed.rs` |

Read [operations](operations.md), [Windows setup](workers/windows.md), [custom integrations](integrations.md), and [security](access-and-telegram.md) for the human flows. [Documentation status](documentation-status.md) states provisioning and acceptance limits.
