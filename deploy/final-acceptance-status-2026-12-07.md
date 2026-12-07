# Forest acceptance status — 2026-12-07

The approved two-worker Windows trial passed signed worker replacement and reconnect. The current checkout passed 700 PostgreSQL-backed Rust tests and built for Linux and Windows GNU. Production acceptance remains open.

## Current checkout verification

The complete locked Rust suite ran sequentially with a disposable PostgreSQL 18 fixture. Across 17 test targets, 700 passed, 0 failed, and 0 were ignored. It covered migrations, routing, worker protocol, scheduling, signed update grants, handoff request handling, durable receipt replay, and the mixed-fleet rule that permits `UPDATE_AGENT` only for registered Windows workers while preserving other action targeting. The Windows GNU target check and release build passed with six existing warnings outside the update module. The Linux release build and the scoped formatting and whitespace checks passed.

```sh
TEST_DATABASE_URL='postgresql://.../postgres?sslmode=disable' cargo test --locked --manifest-path rust/app/Cargo.toml -- --test-threads=1
cargo check --locked --target x86_64-pc-windows-gnu --manifest-path rust/app/Cargo.toml
cargo build --locked --target x86_64-pc-windows-gnu --release --bin 9r --manifest-path rust/app/Cargo.toml
```

| Windows artifact | Bytes | SHA-256 | Evidence |
| --- | ---: | --- | --- |
| Signed Azure trial release | 33,638,400 | `3e358e80329ca0563441aa7967297207e35e66f6053b0e59a0209e4f11de5cfb` | Installed and verified on both VMs |
| Rebuilt current checkout | 33,639,424 | `c90c276e79ac58fa07917560369adb874a6fb385b64e1103fbbdf0385967d14f` | Windows GNU build passed. Live deployment remains open. |

The current checkout includes the hardened handoff, which derives its paths from the worker root, uses same-volume executable replacement, and verifies the prior executable digest before rollback. The trial used the earlier release. PowerShell 7.4.13 on Linux parsed the generated launcher and passed seven helper cases covering replacement, resume after replacement, changed-stage rejection, verified rollback, changed-backup rejection, symlink rejection, and interrupted compensation. Windows PowerShell, NTFS, DPAPI, and Task Scheduler behavior for the hardened build still need a Windows run. The current Linux executable has SHA-256 `bb3d2b41c99a5becf9fe021571667ad1b9c5180c5c44639c384b4e8b6697bac9`. Test output is in `/tmp/forest-resume-pg.SfGAw7qh/`, and the PowerShell log is in `/tmp/forest-powershell-handoff.BW7XrEz0/check-handoff.log`.

Chrome and Playwright exercised the embedded deployment wizard served by that Linux binary against a disposable local PostgreSQL 18 master. Missing release configuration disabled updates. With a release configured, the wizard showed the configured directory, required review and fresh administrator MFA, and created a signed two-target request with `PC01` as canary. The operator could view deployment history and received HTTP 403 for release configuration. The browser check used offline fixture workers. The master, browser, and database stopped afterward. Evidence is in `/tmp/forest-update-ui.Q8utnV/browser.log`.

## Approved Azure Windows trial

Resource group `forest-win-20261207-084140` contained two Windows Server 2025 CPU-only VMs and had a five-hour TTL. A local PostgreSQL-backed `9r serve` master was reachable over temporary HTTPS/WSS. Both workers connected outbound. Following fresh administrator MFA, the signed `UPDATE_AGENT` rollout ran on `PC01` as canary and then `PC02`, with batch size 1.

| Worker | Rollout | Durable events | Installed release digest | After replacement |
| --- | --- | --- | --- | --- |
| `PC01` | Succeeded | Accepted, complete | Matched | Reconnected and scheduled task present |
| `PC02` | Succeeded | Accepted, complete | Matched | Reconnected and scheduled task present |

The baseline and candidate differed by one byte in the PE checksum. That verifies signed executable replacement and reconnect mechanics. A version-to-version upgrade remains untested. Scheduled tasks ran as SYSTEM to match the Azure Run Command DPAPI identity. Production standard-user logged-out boot and GPU readiness remain unverified.

Azure confirmed the resource group absent. The deletion service returned success with exit status 0. The trial master, release server, tunnels, and disposable PostgreSQL fixture were stopped. Ports 20127, 18080, and 55439 have no listeners. Private receipts are under `~/.local/state/forest-windows-acceptance/20261207-084140/`.

## Operations and remaining acceptance

- Deploy `9r serve` on Render, VPS, or Docker behind a public TLS hostname with `DATABASE_URL` configured. Set each worker's control URL to `wss://<master-host>/ws/v1/workers` at enrollment. Worker-initiated WSS on TCP 443 lets workers behind CGNAT connect without inbound ports or static IPs. The trial demonstrated outbound WSS and reconnect. Office ISP and proxy behavior remains untested. See [Master Deployment](master-deployment.md) and [Windows Worker Setup](windows/README.md).
- In the dashboard, open Deployments and select `UPDATE_AGENT`. The action uses `WORKER_RELEASE_BASE_URL` on the master. Host `release.json`, `release.json.sig`, and `9r-windows-x64.exe` at a versioned HTTPS directory with direct HTTP 200 responses. A missing or invalid URL disables updates while other signed lifecycle operations remain available. See [Windows Updates](windows/README.md#master-controlled-in-place-worker-updates).
- Workers can route through owner-approved OpenAI-compatible endpoints or supervise approved local runtimes. Approved command profiles run with the worker account's permissions. The previous Windows trial exercised command fanout and custom text, embeddings, image delivery, and MP3 speech. Its requested PNG decoded as JPEG, and its automatic endpoint process restart failed. Local verification covered the later fixes. The final update trial made no inference provider calls, so those live results stand. Neither trial requested video generation. See [Earlier Windows Trial](windows-trial-2026-12-06-final.md), [Custom Endpoints](worker-openai-compatible.md), and [Worker Commands](worker-commands.md).
- `llama-server` is the native GGUF baseline. Endpoint support depends on the model. Approved runtimes or endpoint profiles cover other generation capabilities. Comparable speed measurements need the actual GPU, GGUF model, quantization, and context size. Windows 11 CUDA offload, CPU fallback rejection, real ComfyUI generation, and logged-out standard-user boot remain unverified. See [Engine Research and Hardware Gates](real-machine-acceptance.md#gguf-engine-choice-and-api-scope).
- An independent review of the handoff excerpt identified two recovery limits. If the worker stops before the launcher marker is written, the previous executable starts and reports the replacement failed on reconnect. The operator must retry the rollout. If rollback cannot verify the previous executable, the worker stops and keeps the failure receipt. The master sees the worker go offline, and the terminal failure report waits for local recovery and reconnect. Full independent source review remains open because reviewers could not access the checkout.
- The approved Azure trial has been used and cleaned up. The final local regression suite completed afterward and the disposable PostgreSQL fixture is stopped. A Windows host is required to verify the exact rebuilt release, live rollback, and automatic custom endpoint process recovery. Model lifecycle rollback, real media delivery, production quotas, Telegram delivery, and the remaining operational drills still need deployment acceptance.
