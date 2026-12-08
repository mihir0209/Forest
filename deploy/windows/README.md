# Worker bootstrap trust inputs

For step-by-step installation and background operation, use the [Windows worker guide](../../docs/workers/windows.md). This page defines the bootstrap/release/update contract. `setup-worker.ps1` installs the worker; it does not install llama.cpp, ComfyUI/Python, drivers, workflows or models. The [script inventory](../../docs/scripts-and-cli.md) states the automation boundaries.

Run `setup-worker.ps1` as the standard account that will own the worker and its
DPAPI credential. Supply the worker ID, WSS control URL, writable root, HTTPS
release directory, a **trusted local** Ed25519 public key in SPKI PEM format,
and its SHA256 fingerprint obtained through an independent trusted channel.
The script requires already installed trusted OpenSSL 3 and curl >= 8.4.0
executables. Setup checks the curl version because older releases do not
enforce streaming size limits when Content-Length is absent. It never
downloads a verifier or accepts a downloaded key as its trust anchor.

The release directory must contain `9r-windows-x64.exe`, `release.json`, and
`release.json.sig`. The JSON is UTF-8 and contains:

```json
{"format":"forest-release-v1","filename":"9r-windows-x64.exe","sha256":"<64 lowercase hex digits>","bytes":12345}
```

The signature is the raw 64-byte Ed25519 detached signature over the exact
`release.json` bytes. The release workflow creates those bytes from
`9r-windows-x64.exe` and signs them with the configured GitHub Actions secret
`RELEASE_ED25519_PRIVATE_KEY`. That private key must match the public key that
operators provision through a trusted channel. Do not create a production trust
key for a single release. If the workflow secret is missing or invalid, the
release job fails before publishing a worker-installable release.

For an offline release, securely provide the same approved PKCS#8 PEM private
key through the environment without putting it in a command argument or a
file in the repository, then run:

```sh
node scripts/create-release-manifest.mjs release-assets/9r-windows-x64.exe release-assets/release.json release-assets/release.json.sig
```

The script writes the exact UTF-8 JSON bytes with no trailing newline and the
raw detached signature. Verify the signature with the corresponding trusted
public key before publishing:

```sh
openssl pkeyutl -verify -pubin -inkey release-public.pem -rawin -in release-assets/release.json -sigfile release-assets/release.json.sig
```

Verification happens before executing downloaded code. The binary's SHA-256
and byte length must also match the signed manifest.
The manifest is limited to 64 KiB, the signature must be exactly 64 bytes,
and `bytes` must be a JSON integer from 1 through 536870912 (512 MiB).
Verified HTTPS downloads refuse redirects and abort before writing beyond
these limits, including chunked responses and responses without
Content-Length. The executable's transfer limit is its authenticated byte
count. Failed or incomplete downloads are deleted from the temporary folder.

## Master-controlled in-place worker updates

Set `WORKER_RELEASE_BASE_URL` on the master to the HTTPS directory containing
the three release files above. The master validates the value and signs three
short-lived source grants for the exact paths `release.json`,
`release.json.sig`, and `9r-windows-x64.exe`; dashboard requests cannot provide
or override these URLs. The release directory must be a static, exact URL with
no credentials, query, or fragment. All downloads reject redirects, so do not
use GitHub's `/releases/latest/download` endpoint or another URL that redirects.
Use a versioned object-storage/CDN directory that returns the files directly
with HTTP 200. Keep the files fixed for the entire rollout so every batch
receives the same release tested by the canary. GitHub release asset URLs, including tag-specific download URLs,
normally redirect and therefore cannot be used directly for this directory.

The detached release signature must verify with the worker's pinned
`config/deployment-public.pem` key. Provision that public key through the
existing trusted setup process, and configure the matching signing key on the
master. An admin can create an `UPDATE_AGENT` deployment for one worker, a
canary, a LAN group, or all workers. Use a canary and a small batch first; each
worker independently checks the pinned signature, exact artifact name, signed
byte count, SHA-256, HTTPS source, and response limits before installation.
Updates are currently supported on Windows workers; other operating systems
fail the operation without replacing their binary.

The worker downloads into its protected staging area, verifies the candidate,
then stages it beside `bin/9r.exe` so replacement stays on the same volume. A
managed PowerShell launcher runs the handoff after its native worker child
exits. The handoff rechecks the staged digest, preserves the previous executable
as `bin/9r.exe.previous-<operation-id>`, and installs the candidate. The same
launcher then starts the replacement using the existing protected config,
without stopping its scheduled task or changing its account. This avoids
waiting for a task that is kept running by the recovery launcher itself.
If replacement fails, the helper writes a durable failure receipt under
`state/` before attempting rollback, then records whether compensation completed.
If rollback cannot restore a usable executable, it preserves the handoff request
and the launcher stops for operator recovery instead of launching a broken file.
When the worker next starts, it imports that receipt into its SQLite operation
journal and replays the failed `OP_RESULT` after the master resends the signed
operation. An operator may need to restore the executable or start the task
before reconnect can occur. After a successful replacement reconnects and registers, the
operation journal reports whether the running executable has the verified new
digest. That `OP_RESULT` confirms the binary digest and WSS registration.
If the replacement cannot start or reconnect, restore the retained executable
from the worker host. Confirm runtime health separately through the
normal master heartbeat/status flow. The update intent and previous executable
remain available for recovery; retain the backup until that separate health
check passes.

Updates require the current managed launcher protocol. Older launchers or
manually launched workers reject `UPDATE_AGENT` before downloading a candidate.
To upgrade an existing installation's launcher, stop its scheduled task, then
run `9r.exe worker repair-launcher --config <root>\config\worker.json` under the
original enrollment account and start the same task again. The command requires
the worker instance lock to be available and refreshes only `start-worker.cmd`
and `start-worker.ps1`; enrollment credentials and configuration remain intact.
After a task restart the launcher advertises its protocol to the native child.
The generated script is validated before updates; custom launchers need their
own independently tested update process.

`-ValidateOnly` validates paths, ID, URLs, and the pinned local key fingerprint
without downloading, initializing, or changing scheduled tasks. Worker task
definitions are also exposed as a pure Rust `worker_install_script` function
for tests. `-InstallService` prompts with Windows Get-Credential in the task
registration process. The credential is passed directly to Task Scheduler
in memory, never in the 9r/PowerShell command line or a file. Registration uses
an at-startup trigger with a 45-second delay, Limited run level, IgnoreNew,
restart on failure (up to 999 attempts, one-minute intervals), and no execution
time limit. The generated wrapper continuously checks `logs\startup.log` before
each redacted output or retry-status line and rotates at 16 MiB, keeping one
archive, `logs\startup.log.1`. An already oversized active startup log contributes
only its most recent 16 MiB to that archive on the next line. Set
`FOREST_CONTROL_URL` in the task environment to override the protected JSON
endpoint; startup/reload validates it as strict WSS. The script never substitutes
a different logon type. A registration failure reports only a fixed stage label
and numeric exception `HResult`, not the raw exception or account details. This
registration exception value is distinct from the later Task Scheduler
`LastTaskResult` for an attempted task launch; do not interpret them interchangeably.

Successful `install-service` / `-InstallService` means **registered only**.
The installer does not start the task. Task launch, master readiness, and
logged-out reboot remain unverified.

Native runtime capture separately limits each active `.log` and its single
`.log.1` archive to 1,048,576 bytes (1 MiB). Initialization trims oversized active
and archive files to their most recent bytes; files already within the limit
retain their contents. Appends rotate before crossing the limit, replacing the
one archive. An individual record larger than the limit is rejected. Runtime
output is redacted while numeric GPU-offload counts and fixed fault notices
remain available. Active and archive paths reject symlinks, Windows reparse
points, and non-regular files; Unix also rejects hard links. Private Unix modes
and the existing Windows account-only ACL routine apply to both files. These
checks do not guarantee protection against malicious same-account path races.

Portable filesystem/capture tests exercise the production runtime limit locally;
Unix-specific tests cover links and permission modes. This local evidence does
not establish Windows execution, reparse-point or ACL behavior, generated
PowerShell execution, Task Scheduler launch, DPAPI decryption, CUDA readiness,
or sign-in-screen reboot acceptance. Those require authorized Windows checks.

## Explicit launch observation

An authorized operator can separately request a launch under the same standard
account. Use the exact `$WorkerId` and `$Root` already supplied to setup, so the
task name is `AI-Cluster-<WorkerId>`; do not guess or enumerate account names.
First confirm the known task is not already running and that no worker from
`$Root\bin\9r.exe` is present. An existing instance prevents this procedure from
establishing a fresh launch; do not stop it as part of this check.

Run the following deliberately, not as part of installation. It requests one
start and uses a 120-second observation window, five seconds apart, stopping early
when the exact worker executable is observed. Retain only task state, numeric
`LastTaskResult`, and worker presence; do not collect account details, command
lines, credential objects, or raw event messages.

```powershell
$TaskName = "AI-Cluster-$WorkerId"
$WorkerExe = Join-Path $Root 'bin\9r.exe'
Start-ScheduledTask -TaskName $TaskName -ErrorAction Stop
$deadline = [DateTime]::UtcNow.AddSeconds(120)
do {
    $task = Get-ScheduledTask -TaskName $TaskName -ErrorAction Stop
    $info = Get-ScheduledTaskInfo -TaskName $TaskName -ErrorAction Stop
    $worker = @(Get-Process -Name '9r' -ErrorAction SilentlyContinue |
        Where-Object { $_.Path -eq $WorkerExe })
    [pscustomobject]@{
        TaskState = $task.State
        LastTaskResult = [uint32]$info.LastTaskResult
        WorkerPresent = ($worker.Count -gt 0)
    }
    if ($worker.Count -gt 0) { break }
    $remaining = ($deadline - [DateTime]::UtcNow).TotalMilliseconds
    if ($remaining -le 0) { break }
    Start-Sleep -Milliseconds ([int][Math]::Min(5000, $remaining))
} while ([DateTime]::UtcNow -lt $deadline)
```

A successful start-request exit, a task state/result snapshot, a process sample,
or the worker instance lock is not master/runtime readiness. If a command fails
or the worker is not observed within this window, stop the check; an inability
to inspect process paths is inconclusive. Inspect only this known task's history
locally and retain the numeric failure code, not the raw event message. Error
1326 / 2147943726 before worker startup is an account-logon stage failure of
unknown cause, not DPAPI evidence. Refer that stage to the authorized account
owner/IT for diagnosis under the existing identity; do not infer a credential,
account-policy, or DPAPI cause from this code alone. A wrapper/native startup
failure, a DPAPI error from an actually started worker, and a WSS/readiness
failure are separate later stages. This procedure has not been executed locally;
PowerShell/Windows execution is unavailable in the local repair environment.

Windows acceptance still requires a real sign-in-screen reboot test: DPAPI
decryption, CUDA readiness, outbound WSS, and recovery after worker/master
restart. This bootstrap does not claim those hardware tests have run.
