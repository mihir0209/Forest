# Forest documentation

Use these guides to deploy Forest, enroll machines, store models, and operate inference. Commands refer to the existing **`9r`** executable. Examples use illustrative hostnames, worker IDs, versions, and hash placeholders; replace them with values you have approved. They are configuration instructions, not demonstration services or test credentials.

## Choose a task

| Task | Guide |
| --- | --- |
| Understand the components and choose a deployment | [Architecture](ARCHITECTURE.md) |
| Bring up your first master and worker | [First working cluster](getting-started.md) |
| Deploy with Render, Docker, or a VPS | [Master deployment](../deploy/master-deployment.md) and [Docker](../DOCKER.md) |
| Configure environment variables and signing keys | [Configuration](configuration.md) and [`.env.example`](../.env.example) |
| Enroll a Windows PC and run without an open console/browser | [Windows worker](workers/windows.md) |
| Run a Linux worker with crash cleanup | [Linux worker](workers/linux.md) |
| Install and register a GGUF model for llama-server | [llama.cpp](workers/llama-cpp.md) |
| Prepare ComfyUI and register its checkpoint paths/workflows | [ComfyUI](workers/comfyui.md) |
| Download to a chosen folder, save a recipe, or sync over LAN | [Models and storage](models.md) |
| Connect another framework or supervise a local API process | [Custom integrations and commands](integrations.md) |
| Upgrade, drain, recover, or inspect a machine | [Operations](operations.md) |
| Configure users, MFA, and multiple Telegram administrators | [Accounts and Telegram](access-and-telegram.md) |
| Use client APIs and durable job events | [API flows](api.md) |
| Find the right installer/build/verification script | [Scripts and CLI reference](scripts-and-cli.md) |
| Build or run isolated tests | [Development](development.md) |
| Diagnose connection, startup, path, or readiness failures | [Troubleshooting](troubleshooting.md) |
| Review known gaps and the scope of this documentation | [Documentation status](documentation-status.md) |

## Read an operational contract

The task guides above link to the following implementation references when you need field limits, signing details, or recovery semantics:

- [Worker runtime](../deploy/worker-runtime.md), [Windows trust and update contract](../deploy/windows/README.md), and [endpoint startup](worker-endpoint-startup.md).
- [Signed model lifecycle](../deploy/model-lifecycle.md), [stored packages](../deploy/stored-models.md), and [approved commands](../deploy/worker-commands.md).
- [Endpoint profiles](../deploy/worker-openai-compatible.md), [media execution/storage](../deploy/worker-media.md), and [cluster security](../deploy/cluster-security.md).
- [Scheduling](../deploy/cluster-scheduling.md) and [deployment/acceptance document index](../deploy/README.md).

## Reading older material

The repository contains dated acceptance reports, implementation plans, legacy gateway documentation, and a previous documentation website in `gitbook/`. Treat dated reports as evidence for the revision and environment they name. Treat plans and [the specification](../FOREST_CLUSTER_SPEC.md) as design context. This index and the guides it names are the current Forest operator documentation.
