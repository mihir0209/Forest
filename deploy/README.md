# Forest deployment references and acceptance records

Start with the [Forest operator documentation](../docs/README.md). This directory contains detailed implementation contracts, host templates and dated evidence. It is not a sequence of scripts to execute automatically.

## Current deployment and contracts

| Document | Use |
| --- | --- |
| [Master deployment](master-deployment.md) | Single Render/Docker/VPS master, PostgreSQL/TLS, readiness and replacement |
| [Windows trust and updates](windows/README.md) | Bootstrap inputs, signed release format, startup observation and update recovery |
| [Worker runtime](worker-runtime.md) | Pins, native readiness, process-tree/heartbeat/stream boundaries |
| [Model lifecycle](model-lifecycle.md) | Signed immutable manifests/operations, canaries/batches and replay |
| [Stored models](stored-models.md) | Custom locations, recipes, downloads, direct LAN sync and local recovery |
| [Custom API profiles](worker-openai-compatible.md) | Exact endpoint configuration, identity, capabilities and media contracts |
| [Endpoint startup](../docs/worker-endpoint-startup.md) | Locally approved persistent process ownership and readiness |
| [Commands](worker-commands.md) | Local execution grants, argument policies, bounds and uncertain outcomes |
| [ComfyUI/media](worker-media.md) | Workflow/runtime pins, private S3/R2 uploads, receipts and delivery |
| [Security and Telegram](cluster-security.md) | Persisted sessions/RBAC, MFA/CSRF, numeric bot bindings and audit/outbox |
| [Scheduling](cluster-scheduling.md) | Exact identity, resource leases and loaded/cold admission |
| [Rust development](rust-development.md) | Build profile, shared-host memory constraints and test isolation |

The systemd templates are [`9router-master.service`](systemd/9router-master.service) and [`9router-worker.service`](systemd/9router-worker.service). Their filenames are retained compatibility names. The current Windows bootstrap is [`windows/setup-worker.ps1`](windows/setup-worker.ps1). Read [its human setup flow](../docs/workers/windows.md) before running it.

The retained [`k8s/`](k8s/README.md) manifests are legacy gateway examples with replica/probe assumptions that do not match the documented Forest single-master deployment. The root [Docker guide](../DOCKER.md) explains the supported container path.

## Acceptance runbooks

- [Cluster acceptance](cluster-acceptance.md) and [gateway compatibility acceptance](cluster-gateway-acceptance.md).
- [Real-machine acceptance](real-machine-acceptance.md) and [Windows trial acceptance](windows-trial-acceptance.md).
- [Frontend and Telegram acceptance](frontend-telegram-acceptance.md).

Review their prerequisites and revision assumptions before use. A runbook is a procedure, not evidence that a check passed. Hardware-specific/fleet-count references in older plans are historical examples; they do not require fourteen machines for every deployment.

## Dated reports and plans

Files containing dates, `results`, `validation`, `PLAN`, `measurements` or `final-acceptance-status` preserve the evidence/design state they explicitly name. Do not combine their successful checks into an unmeasured claim about a newer build. In particular, local fixtures do not prove Windows pre-login/DPAPI, GPU offload, live provider modalities or production Telegram/storage delivery.

The [documentation status](../docs/documentation-status.md) records the current Windows automation gaps and machine-level acceptance required beyond this documentation branch. The [specification](../FOREST_CLUSTER_SPEC.md) remains the target design, not the operator entry point.
