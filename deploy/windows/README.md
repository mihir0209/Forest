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
time limit. At startup and restart the wrapper checks the startup log against
16 MiB and rotates it, keeping one previous file. It does not continuously cap
the log during a single run; continuous rotation remains deferred. Set
`FOREST_CONTROL_URL` in the task environment to override the protected JSON
endpoint; startup/reload validates it as strict WSS. Policy failures require IT;
the script never substitutes a different logon type.

Windows acceptance still requires a real sign-in-screen reboot test: DPAPI
decryption, CUDA readiness, outbound WSS, and recovery after worker/master
restart. This bootstrap does not claim those hardware tests have run.
