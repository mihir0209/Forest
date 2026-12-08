# Set up a Windows worker in the background

This guide installs the Forest worker under a dedicated standard Windows account, chooses its data drive, and registers startup/recovery. Then install the approved [llama.cpp runtime](llama-cpp.md) and/or [ComfyUI runtime](comfyui.md). Forest launches these native engines without opening their browser interfaces.

## What is automated today?

| Requirement | Existing automation |
| --- | --- |
| Verify and install the Forest worker binary | `deploy/windows/setup-worker.ps1`, using a preinstalled verifier and a separately trusted public key |
| Create worker folders, enrollment credential, and launchers | `9r worker init`, called by setup |
| Protect the credential for the worker account | DPAPI CurrentUser and private ACLs |
| Register startup and restart after crashes | `-InstallService` or `9r worker install-service` |
| Start the registered task immediately | Separate `Start-ScheduledTask` command below |
| Install GPU drivers, curl, OpenSSL, llama.cpp, Python, or ComfyUI | **Not automated by the worker setup script** |
| Prepare ComfyUI's complete pinned runtime and workflow | Local provisioning and configuration; see [ComfyUI](comfyui.md) |
| Download models to an approved location and sync copies | Signed master operations; see [models](../models.md) |
| Register an exact Forest model and activate it | Dashboard registration and deployment flows |
| Keep both native engines running all the time | **Not the native worker's execution model**; it owns an active runtime and switches as needed |

There is currently no checked-in Windows script that installs the whole Forest + llama.cpp + ComfyUI + model stack in one unattended pass. The root `install.ps1` and `scripts/install.ps1` are legacy gateway installers, still point to the old release repository, and do not provide Forest's pinned release verification or enroll a worker.

## 1. Prepare the account and paths

Use Windows x64 and a standard account dedicated to this worker. The bootstrap rejects accounts that belong to Administrators, even from an unelevated shell. An administrator may separately install drivers/prerequisites and grant the account the required Task Scheduler/batch-logon rights. Run enrollment and the worker itself under the same identity.

For native GPU execution, install a compatible NVIDIA driver and verify `nvidia-smi`. Also install trusted `curl.exe` **8.4.0 or later** and OpenSSL **3** before running setup. A successful setup TCP preflight does not prove WSS authentication or inference readiness.

Choose a dedicated local directory such as `D:\ForestWorker`. Native managed weights will then live under `D:\ForestWorker\models`. Avoid Windows/system folders, drive roots, another user's profile, network shares, junctions, symlinks, and reparse points. The account must have sufficient disk space for both staged and final files. Do not move the worker root after enrollment as a routine way of changing model storage.

Optional library storage such as `E:\ForestModels` is configured later as a local storage alias. It does not redirect the native runtime's managed `models` tree.

## 2. Obtain trust inputs from the administrator

Before setup, obtain:

- A unique worker ID, such as `pc-office-01`.
- The master's full control URL: `wss://forest.example.com/ws/v1/workers`.
- A fresh enrollment token from **Cluster → Fleet**. Enter it only at the setup prompt; do not put it in a command argument.
- A trusted local Ed25519 SPKI PEM public key and its SHA-256 fingerprint from an independent trusted channel.
- A versioned release directory that serves `release.json`, `release.json.sig`, and `9r-windows-x64.exe` directly over HTTPS with HTTP 200 and no redirects.

GitHub release asset links normally redirect, including tag-specific and `latest/download` links. They cannot be used directly as the bootstrap/update release directory. Use a reviewed static object-storage/CDN directory containing the signed release files. See the [release contract](../../deploy/windows/README.md).

## 3. Install and enroll

Run the repository's reviewed `setup-worker.ps1` from a normal PowerShell session under the worker account. In this example, set `$ExpectedKeySha256` to the fingerprint received from your administrator; computing a hash of an untrusted key is not a trust check.

```powershell
$WorkerId = 'pc-office-01'
$Root = 'D:\ForestWorker'
$ExpectedKeySha256 = '<independently trusted 64-character SHA-256 fingerprint>'

.\deploy\windows\setup-worker.ps1 `
  -WorkerId $WorkerId `
  -ControlUrl 'wss://forest.example.com/ws/v1/workers' `
  -Root $Root `
  -ReleaseBaseUrl 'https://downloads.example.com/forest/windows/APPROVED_VERSION/' `
  -PinnedPublicKey 'C:\ForestTrust\deployment-public.pem' `
  -PinnedPublicKeySha256 $ExpectedKeySha256 `
  -InstallService
```

Setup verifies the detached release signature and binary size/hash before executing it. It creates private folders, prompts for the enrollment token, initializes DPAPI protection, copies `9r` into `bin`, and installs the pinned key.

`-InstallService` prompts for credentials for **the same account**. The password is passed to Windows Task Scheduler in memory, not saved in a Forest file or command argument. Windows retains the task's logon credential. This is a credential-backed startup task, not a passwordless/S4U mechanism. Setup does not silently choose a different account or logon mode if registration fails.

`-ValidateOnly` checks the ID, paths, URLs, and pinned key fingerprint without installing anything. It does not verify installed prerequisites, download a release, register a task, connect to the master, or prove runtime readiness.

### Alternative: use an already trusted binary

For CPU-only/endpoint-only workers, the bootstrap's NVIDIA preflight is unsuitable. Provision a trusted binary through your approved local distribution process, then initialize directly:

```powershell
.\9r.exe worker init --worker-id pc-office-01 --control-url wss://forest.example.com/ws/v1/workers --root D:\ForestWorker
Copy-Item -LiteralPath 'C:\ForestTrust\deployment-public.pem' -Destination 'D:\ForestWorker\config\deployment-public.pem'
& 'D:\ForestWorker\bin\9r.exe' worker install-service --config 'D:\ForestWorker\config\worker.json'
```

Verify the trusted key before copying it. `init` refuses to overwrite existing enrollment. An independently trusted installed `9r` can verify an offline release using [`worker verify-release`](../scripts-and-cli.md); never let an untrusted downloaded binary authorize itself.

## 4. Understand the installed layout

```text
D:\ForestWorker\
  bin\9r.exe
  config\worker.json
  config\worker.token                  DPAPI-protected; do not copy between PCs
  config\deployment-public.pem         trusted public key; never a private key
  runtimes\llama.cpp\
  runtimes\ComfyUI\
  models\                              native managed model versions
  staging\                             verified downloads and update staging
  state\operations.sqlite              durable command/operation journal
  state\active-models.json              model activation state
  outputs\                             local generation artifacts
  logs\
  start-worker.cmd
  start-worker.ps1
```

Keep the root private to its account. Do not edit the credential or operation journal. Make configuration changes by merging the documented fields into `config\worker.json`; replacing the whole file can discard enrollment identity, endpoints, and existing approvals. Unknown fields and invalid paths/pins fail validation.

## 5. Start and verify the task

Registration does **not** start the task. When ready, start the known task explicitly:

```powershell
$TaskName = "AI-Cluster-$WorkerId"
Start-ScheduledTask -TaskName $TaskName
Get-ScheduledTask -TaskName $TaskName | Select-Object TaskName, State
Get-ScheduledTaskInfo -TaskName $TaskName | Select-Object LastRunTime, LastTaskResult
& "$Root\bin\9r.exe" worker status --config "$Root\config\worker.json"
```

Use the `$WorkerId` and `$Root` from your own setup. If inspecting the known task requires additional local rights, have the authorized host administrator inspect it; do not change the enrolled identity to SYSTEM as a workaround. `worker status` checks the instance lock, **not master connectivity or model health**. Confirm a fresh heartbeat in **Fleet** and healthy exact inventory after configuring an engine.

The startup task uses an at-startup trigger with a 45-second delay, Limited privilege, IgnoreNew, no execution time limit, and StartWhenAvailable. It allows battery operation and up to 999 wrapper-failure restarts at one-minute intervals. The wrapper retries the native process after 60 seconds and rotates redacted startup logs at 16 MiB with one archive.

The task runs without an interactive console session. Native runtime commands do not invoke a browser or ComfyUI's browser-launch batch files. Their HTTP services still exist on loopback; an open browser is not needed for inference. A deliberately launched foreground `worker run` will use your current console and is useful for diagnosis.

## 6. Install engines and models

- [Install llama.cpp and add GGUF weights](llama-cpp.md).
- [Prepare ComfyUI and add checkpoint search paths/workflows](comfyui.md).
- [Download files to a custom location or sync over LAN](../models.md).
- [Connect a different framework or CPU-only service](../integrations.md).

With a valid active profile, the worker warms one selected runtime after master reconciliation. A signed **Activate model** operation switches the selected model after readiness succeeds. Installing both runtime distributions does not make both native engines run continuously. Do not start a second copy on ports 8081/8188 while Forest owns those ports.

## 7. Reboot, stop, repair, and update

Reboot once, leave the PC at the sign-in screen, and verify from the master that the heartbeat and intended runtime recover. This checks real account policy, DPAPI, driver readiness, outbound TLS, and startup timing; registration success does not prove them.

To stop intentionally, stop the known scheduled task and verify its wrapper, worker, and runtime descendants have exited. Killing only `9r.exe` allows the wrapper to restart it. Removing the task alone does not prove a running process stopped.

```powershell
Stop-ScheduledTask -TaskName $TaskName
```

Before repairing launchers or editing configuration, confirm the old task tree and worker instance are stopped. Under the enrollment account:

```powershell
& "$Root\bin\9r.exe" worker repair-launcher --config "$Root\config\worker.json"
Start-ScheduledTask -TaskName $TaskName
```

For signed binary updates, use **Deployments → Update worker binary** with the master-configured release directory. See [operations and recovery](../operations.md#update-workers). Updating the binary does not install engines, change their model catalogs, or upgrade an old launcher automatically.

To remove automatic startup after stopping the task:

```powershell
& "$Root\bin\9r.exe" worker uninstall-service --config "$Root\config\worker.json"
```

That removes the task, not the worker root or its stored models. Revoke a retired worker at the master and retain/delete its files through the host owner's normal process.
