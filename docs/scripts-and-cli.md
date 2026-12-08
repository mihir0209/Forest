# Scripts and CLI reference

Forest's native executable remains `9r` (`9r.exe` on Windows). Old package, unit and release filenames may contain `9router`; those names do not imply that a legacy gateway installer sets up a Forest worker.

## Worker commands

| Command | Purpose |
| --- | --- |
| `9r worker init --worker-id ID --control-url wss://HOST/ws/v1/workers --root PATH` | Create private root, protected enrollment token, copied binary, launchers and journal; refuses existing enrollment |
| `9r worker run --config PATH` | Run native worker in the current process/console |
| `9r worker status --config PATH` | Check exclusive instance lock; connection/runtime health remains unknown |
| `9r worker install-service --config PATH` | Register Windows startup task under the enrolled account; does not start it |
| `9r worker uninstall-service --config PATH` | Remove Windows task; does not erase files or prove a process stopped |
| `9r worker repair-launcher --config PATH` | Windows-only launcher refresh with worker stopped; preserves config/credential |
| `9r worker profile-digest --config PATH --profile MODEL@VERSION` | Print exact approved API profile digest without network access |
| `9r worker profile-secret --config PATH --profile MODEL@VERSION` | Prompt for/protect endpoint credential under the worker account; no overwrite |
| `9r worker command-profile-digest --config PATH --profile ID` | Print local command-policy digest |
| `9r worker verify-release --public-key PATH --manifest PATH --signature PATH --binary PATH` | Verify release with an already trusted installed verifier |

`init` and `profile-secret` accept `--token-stdin` for a deliberately protected automation pipe. Tokens are not accepted as ordinary command-line values. Use an explicit absolute `--config` in services/scripts to avoid selecting another default root. `init` uses `--root`, not `--config`.

## Master and client commands

| Command | Purpose/limit |
| --- | --- |
| `9r`, `9r run`, `9r serve` | Same foreground server behavior; use a service/container supervisor in production |
| `9r healthcheck` | Probe `/ready` when PostgreSQL is configured, otherwise gateway `/api/health` |
| `9r admin recover-mfa --user-id ID --confirm ID` | Deliberate local database-authority recovery for an active admin |
| `9r start`, `status`, `stop`, `restart`, `logs` | Existing local **gateway daemon** management, not worker-fleet commands |
| `9r service install`, `uninstall`, `status` | Existing gateway user-service helpers; not the worker task/systemd guide |
| `9r models`, `9r chat`, `image`, `speech`, `video` | Existing client helpers; use the API contract and `--help` for supported options |
| `9r update` | Existing single-install updater, distinct from signed master-controlled `UPDATE_AGENT` |

The CLI still prints inherited 9Router branding in places. Product documentation uses Forest without inventing a new `forest` command alias. Do not assume that generic client media helpers implement every cluster-specific async/durable response; [the HTTP API](api.md) is the explicit integration contract.

## Windows installation and runtime scripts

| File | Use | Does not provide |
| --- | --- | --- |
| [`deploy/windows/setup-worker.ps1`](../deploy/windows/setup-worker.ps1) | Signed worker bootstrap, trust/input/preflight checks, enrollment, optional task registration | Runtime/driver/Python/model installation, immediate task start, or reboot acceptance |
| Generated `<root>/start-worker.cmd` and `start-worker.ps1` | Same-account background startup, retry, bounded redacted startup logs, signed-update handoff | Model/runtime provisioning or a second native engine slot |
| Root [`install.ps1`](../install.ps1) and [`scripts/install.ps1`](../scripts/install.ps1) | Legacy generic binary installer targeting the old release repository | Forest enrollment or pinned release trust; not the recommended worker bootstrap |
| [`cli/src/cli/tray/tray.ps1`](../cli/src/cli/tray/tray.ps1) | Legacy interactive tray integration | Headless Forest worker operation |

There is **no current one-shot script** that installs llama-server, its compatible CUDA DLLs, ComfyUI/Python/PyTorch, approved workflows, custom model destinations and the worker's pinned configuration. Follow [Windows](workers/windows.md), [llama.cpp](workers/llama-cpp.md), [ComfyUI](workers/comfyui.md) and [models](models.md) in that order as applicable. Do not use a browser-launch batch file or a one-off command deployment to emulate a persistent inference service.

## Build, deployment and verification files

| File | Role |
| --- | --- |
| [`build.sh`](../build.sh) | Build the release Rust binary; `--rebuild-ui` runs the dashboard build and embeds its assets |
| [`scripts/build-embedded-ui.mjs`](../scripts/build-embedded-ui.mjs) | Assemble generated dashboard HTML/RSC/static assets after the Next.js build |
| [`scripts/verify-embedded-ui.mjs`](../scripts/verify-embedded-ui.mjs) | Check current build ID, complete embedded inventory and source/embedded hashes |
| [`Dockerfile`](../Dockerfile) | Self-contained dashboard/Rust build and distroless nonroot master image; UPX off by default |
| [`Dockerfile.distroless`](../Dockerfile.distroless) | Alternate retained build recipe; compression behavior differs; not required by Forest setup |
| [`render.yaml`](../render.yaml) | One paid disk-backed master with `/ready` and externally supplied PostgreSQL secret |
| [`deploy/systemd/9router-master.service`](../deploy/systemd/9router-master.service) | Reviewed/adapted VPS master service template |
| [`deploy/systemd/9router-worker.service`](../deploy/systemd/9router-worker.service) | Linux worker process-tree/cgroup template |
| [`scripts/create-release-manifest.mjs`](../scripts/create-release-manifest.mjs) | Create exact Windows release bytes/signature using the private release-signing environment |
| [`.github/workflows/release.yml`](../.github/workflows/release.yml) | Build native release artifacts, including `9r-windows-x64.exe`, with fresh embedded UI |
| [`scripts/validate-render-blueprint.mjs`](../scripts/validate-render-blueprint.mjs) | Check `render.yaml` against a locally supplied official JSON schema |
| [`scripts/verify-cluster-browser.mjs`](../scripts/verify-cluster-browser.mjs) | Isolated compiled-server/browser acceptance with disposable PostgreSQL and explicit fixtures |
| [`scripts/cluster-preview.mjs`](../scripts/cluster-preview.mjs) | Local real empty master/PostgreSQL launcher; enroll real workers separately |

The preview supports `start`, `status`, `stop`, and `credentials`. It writes a private environment/data directory (default `~/.local/state/forest-preview`) and owns a labeled local Docker database. It is a development convenience, not a production service, Windows installer, or shared test database. The `credentials` command prints a local secret; use it only in a private terminal. Never stop/reconfigure a preview owned by another active task.

The existing root `docker-compose.yml`, Kubernetes files, Cloudflare/Antideploy scripts, npm installer, and old Node server are retained compatibility/development artifacts. They are not the documented Forest master-worker deployment flow. Start with [master deployment](../deploy/master-deployment.md) and [development](development.md) rather than running every script in `scripts/`.
