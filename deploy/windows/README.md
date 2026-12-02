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

The signature is the raw 64-byte Ed25519 detached signature over the **exact
release.json bytes**, including any final newline. Release maintainers sign
with `openssl pkeyutl -sign -inkey signing-private.pem -rawin -in release.json
-out release.json.sig`. The signing key stays outside the repository.
Verification happens before executing any downloaded code; the binary's
SHA256 and byte length must also match the authenticated manifest.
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
restart on failure, and no execution time limit. Policy failures require IT;
the script never substitutes a different logon type.

Windows acceptance still requires a real sign-in-screen reboot test: DPAPI
decryption, CUDA readiness, outbound WSS, and recovery after worker/master
restart. This bootstrap does not claim those hardware tests have run.
