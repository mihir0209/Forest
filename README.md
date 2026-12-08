# Forest

Forest manages a fleet of inference machines from one master. The master serves the dashboard, client APIs, worker connections, model catalog, deployments, and Telegram administration. Each worker connects outward to the master and supervises locally approved inference engines or connects to an approved API.

The executable is still named **`9r`**. Forest builds on 9Router's Rust gateway and preserves its provider routing. Existing command names, database identifiers, and some filenames retain the old name for compatibility.

**[Read the Forest documentation](docs/README.md)** · **[Set up a Windows worker](docs/workers/windows.md)** · **[Download and sync models](docs/models.md)** · **[Deploy the master](deploy/master-deployment.md)**

## How it fits together

```mermaid
flowchart LR
    Browser[Dashboard] --> Master[Forest master: 9r serve]
    Clients[AI clients] --> Master
    Telegram[Telegram webhook] --> Master
    Master <--> PG[(PostgreSQL)]
    Workers[PC workers: 9r worker run] -->|Outbound WSS| Master
    Workers --> Llama[Loopback llama-server]
    Workers --> Comfy[Loopback ComfyUI]
    Workers --> Endpoint[Approved local or HTTPS API]
    Workers -->|Pinned HTTPS on a private network| Peer[Another worker's stored models]
```

Deploy one master on Render, a VPS, or Docker with PostgreSQL and a stable public HTTPS address. Production serves the embedded Next.js dashboard from the Rust binary; it does not need a separate Node dashboard service. Workers do not need public IP addresses or inbound internet ports for control and inference traffic.

## Start here

1. **Master:** build or obtain a trusted Forest `9r` binary. Configure PostgreSQL and private environment values using [the root environment template](.env.example) and the [master deployment guide](deploy/master-deployment.md). Start `9r serve` and check `/ready`.
2. **Account:** sign in, open **Cluster → Security**, enroll an authenticator, and verify a code before sensitive administration.
3. **Worker:** create a worker enrollment in **Cluster → Fleet**, then follow the [Windows](docs/workers/windows.md) or [Linux](docs/workers/linux.md) guide under that machine's worker account.
4. **Engine:** provision [llama.cpp](docs/workers/llama-cpp.md), [ComfyUI](docs/workers/comfyui.md), or an [OpenAI-compatible integration](docs/integrations.md).
5. **Models:** choose a destination, [download or sync the files](docs/models.md), register the exact inference identity, and activate it. A stored download alone does not make a model serveable.
6. **Use:** submit a job in **Cluster → Chat**, inspect **Jobs**, or configure an API client with `cluster/<model_id>@<version>`. See the [API guide](docs/api.md).

## Windows background operation

Forest's worker can run at startup under a standard Windows account and own its inference process trees. Native llama-server and ComfyUI bind to loopback; Forest does not open their browser interfaces. The active model is warmed up after connection/reconciliation and checked before it is advertised as ready.

The existing [`setup-worker.ps1`](deploy/windows/setup-worker.ps1) verifies and installs the Forest worker, initializes its local enrollment state, pins its deployment key, and can register its startup task. **It does not install llama.cpp, ComfyUI, Python, GPU drivers, or models.** The [Windows guide](docs/workers/windows.md) lists those steps and the remaining automation gaps. A native worker serves one attempt at a time and switches runtimes; keeping both engines continuously running is a separate deployment arrangement.

## Documentation scope

The [documentation index](docs/README.md) describes implemented behavior and links the detailed operational contracts in `deploy/`. The [cluster specification](FOREST_CLUSTER_SPEC.md) records the target design; it is not an installation checklist or proof that every target-platform combination has passed acceptance.

Older translated 9Router guides and Cloudflare deployment material are retired as Forest setup instructions. The [documentation status page](docs/documentation-status.md) explains what was replaced and what still needs machine-level verification.

## Build and contribute

See [development and verification](docs/development.md) for the Rust workspace, embedded dashboard build, test isolation, and low-memory build rules. Start with:

```sh
cargo check --locked --manifest-path rust/app/Cargo.toml
```

Building the complete binary with a fresh dashboard uses `./build.sh --rebuild-ui` after installing the frontend build dependencies. End users of a prebuilt master do not need Node.js; ComfyUI workers do need their approved Python/runtime distribution.

Forest retains the repository's [MIT license](LICENSE).
