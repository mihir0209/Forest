# Troubleshoot Forest

Start with the failing stage and preserve the relevant job/deployment/worker ID, timestamp, numeric task result and sanitized correlation ID. Do not include credentials, MFA secrets, bot tokens, signed download URLs or protected credential files in a report.

## Login reports origin or CSRF forbidden

Use the exact configured browser origin. `localhost`, `127.0.0.1`, ports and schemes are separate origins. Production requires public HTTPS and secure cookies. Local HTTP needs **all** [local authentication overrides](configuration.md#local-browser-access-over-http), including `AUTH_COOKIE_INSECURE_LOCAL_DEV=true` with development mode. Restart with the changed environment; a file edit alone does not affect a running native process.

Let the dashboard refresh session status after login and after role/credential changes. Browser mutations need the session cookie, approved `Origin`, and current CSRF token. An API client carrying stale cookies still enters the cookie boundary even if it adds an API key. Check reverse-proxy Host preservation. An expired login cookie can authenticate anew, but an unapproved origin cannot.

## Authenticator cannot enroll or verify

First enrollment does not require prior MFA. Check that you have a persisted user session and that master `FOREST_MFA_KEY_B64` decodes to exactly 32 bytes. Replacement/disable require a fresh code from the current authenticator. Codes are one-use; wait for the next thirty-second window after reuse/throttling and check the device/master clocks.

If the authenticator is lost, use [local administrator recovery](access-and-telegram.md#replace-disable-or-recover) through the master host. Do not edit database assurance timestamps or rotate the encryption key to bypass the account state.

## Master health succeeds but cluster is unavailable

Check `/ready`, not only `/api/health` or `/health`. Confirm a reachable PostgreSQL URL, trusted remote certificate/hostname, applied startup recovery and single-master ownership. An internal managed-database URL may use a private/self-signed certificate that the Rust WebPKI adapter cannot trust; use the documented [external Render database URL](../deploy/master-deployment.md).

A second live owner prevents recovery. Stop an unintended duplicate through its own supervisor; do not remove locks or force takeover from a live master. Restore the database/ownership dependency and inspect readiness again. SQLite gateway mode does not supply a distributed cluster database.

## Worker does not appear online

Check the stages in order:

1. **Bootstrap:** was the signed binary verified before execution? Did prerequisite/trust validation pass?
2. **Task registration:** did it register under the same standard account? Registration is not launch.
3. **Task launch:** start the known `AI-Cluster-ID` task deliberately and inspect its numeric state/result and exact process presence.
4. **Credential load:** did an actually launched worker load its account-protected credential and private config?
5. **Network/authentication:** is the full WSS URL current, public TLS valid, enrollment/reconnect credential accepted, and the proxy forwarding upgrades?
6. **Registration:** does the master show the new session and a heartbeat within its freshness window?

`worker status` reports only the root's instance lock. A Task Scheduler logon failure before the worker starts does not prove a DPAPI fault. Error 1326/2147943726 is an account-logon stage failure with an undetermined cause; investigate under the authorized identity rather than switching to SYSTEM/S4U. The [Windows contract](../deploy/windows/README.md#explicit-launch-observation) has a bounded observation procedure.

An empty connected worker is valid. Configure a runtime or endpoint before expecting inference. If re-enrollment revoked old credentials, follow the deliberate enrollment repair procedure with a fresh token; do not copy another machine's DPAPI token.

## Worker is online but model/job is unavailable

Check exact model ID/version, manifest digest, runtime version, capability/workload, current verified inventory, health, active state, drain status, capacity, leases and disk/VRAM. A stored package recipe is not a signed native model install or engine registration. A registered catalog row can remain unavailable.

Open the job's technical timeline and attempt instead of assuming a generic `FAILED` event is a provider outage. Explicit `cluster/...` selection never substitutes a working different model. Old catalog registrations from an earlier trial can remain visible without a connected worker; retire them through intended catalog operations rather than adding fake availability.

## llama-server starts but readiness fails

Verify the approved executable digest/read-only state, complete matching DLL distribution, runtime version, actual GGUF hash/path, supported fixed flags, and port ownership. Inspect bounded logs for positive layer offload and actual measured VRAM increase. `/health` and `/v1/models` must succeed with the exact served identity.

No GPU or CPU fallback fails the native contract. Use a separately managed CPU service and an [endpoint profile](integrations.md) when that is the intended deployment. An embedding profile also needs a correct pooled-vector readiness result and compatible dimensions.

## ComfyUI fails before or during warmup

Check the exact [runtime layout](workers/comfyui.md), compatible Python/PyTorch/CUDA, full immutable pin list, default checkpoint directory and JSON-as-YAML search paths. A stock portable ZIP's extra nesting does not match the expected `main.py` path. Do not move just one Python file out of its application tree.

Install the signed checkpoint before adding its initial workflow to worker configuration. Check each API-workflow binding/node ID, unique checkpoint basename and exact signed package. Models needing custom nodes or unsupported fixed flags cannot run in the current native supervisor. The workflow must produce a valid 64×64 one-step warmup and measured GPU readiness before it is advertised as loaded.

## Download or custom path is rejected

Check approved master/worker HTTPS prefixes, exact source bytes/hash, available disk including staging, supported artifact extensions, and portable relative names. For Hugging Face, use repository ID plus an accepted revision/immutable commit; gated login and large files without publisher SHA-256 are unsupported.

Choose a locally approved storage alias, not a remote arbitrary absolute path. Ensure the directory is private, local, and free from symlinks/junctions/reparse points; native inference still uses `<root>/models`. Linux service filesystem rules must permit the external alias too. An existing immutable destination must match its recipe and every byte; choose a new version/path for different content.

## LAN sync cannot connect

Enable `lan_sync` on both workers with distinct current private addresses and their own TLS identities. Ensure the source has a verified receipt for this recipe/path, the destination alias exists, port is at least 1024, firewalls allow the trusted private subnet and Wi-Fi/client isolation permits peer traffic. Private VPN/overlay routing is needed across separate sites; master WSS does not relay model bytes or punch CGNAT holes.

Check expiry and advertised destination/source addresses after DHCP changes. Keep the pinned certificate/key with its owner. Do not disable TLS validation or expose the transfer listener publicly to repair a LAN route.

## Command text box is unavailable

Commands default to disabled. Approve a profile locally on each target, restart, and verify fresh advertised policy. `fixed` permits no remote text, `remote_args` permits bounded literal argument lines, and `shell_command` permits the owner's intentionally approved interpreter command string. The dashboard cannot escalate a fixed profile into a shell grant.

For a failed result, inspect bounded exit status/output/timeout and OS permissions. `interrupted_unknown` disables automatic retry because side effects may already exist. One-off command descendants are cleaned up at the operation boundary; use a persistent supervisor for inference services.

## Update action is disabled or fails

Check matching signing keys, master `WORKER_RELEASE_BASE_URL`, direct immutable HTTPS HTTP 200 responses for all three files, exact signature/size/hash, Windows platform and current managed launcher. GitHub download redirects are incompatible. Repair launchers only with the worker stopped under its enrollment account. The [update contract](../deploy/windows/README.md#master-controlled-in-place-worker-updates) explains backup/rollback receipts and local recovery.

## Generated media or Telegram does not arrive

For media, verify the actual engine route/capability, supported response format, approved artifact origins, private S3/R2 configuration, quota and completed durable upload receipt. A provider returning a URL does not automatically make it a settled Forest asset. Repeated paid generation is not a storage diagnostic.

For Telegram, follow [webhook recovery](access-and-telegram.md#restore-a-changed-public-url): current public HTTPS URL, matching secret header, registered webhook, active numeric account binding, optional restrictions, private chat and fresh own-session authorization for mutations. Check outbox/probe delivery status. A queued message is not a received message.

## UI changes do not appear

Rebuild the dashboard and embedded assets, verify the current build hashes, then rebuild/restart the intended Rust binary. `npm run build` alone does not replace an already running native executable. Keep production credentials/state separate from local acceptance. See [development](development.md).
