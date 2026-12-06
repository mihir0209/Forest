# Worker bootstrap trust inputs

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
