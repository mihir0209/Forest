# Locally approved worker commands

Command execution is disabled by default: `command_profiles` in worker.json is empty. A worker owner can approve executable paths, argument vectors, a working directory, environment names/values, and finite limits locally. Restart the worker after editing its configuration. Commands run as the worker OS account, without elevation, through the existing Windows Job Object or Unix process-group supervision boundary. One operation and one inference attempt remain the worker limits; the deployment scheduler prevents overlap.

Example fixed profile on Linux:

```json
{
  "command_profiles": [{
    "id": "identity",
    "executable": "/usr/bin/id",
    "args": [],
    "cwd": null,
    "inherit_env": [],
    "env": {},
    "timeout_secs": 10,
    "max_output_bytes": 4096,
    "parameters": {"mode": "fixed"}
  }]
}
```

On Windows an equivalent executable is `C:\\Windows\\System32\\whoami.exe`. Paths must be absolute. An omitted cwd uses the dedicated worker root. Environment inheritance is cleared; only locally listed `inherit_env` names and locally configured `env` values are passed. If a program needs Windows runtime variables such as `SystemRoot`, approve their names locally. The executable is invoked directly: there is no implicit shell parsing, variable expansion, or remote choice of executable, cwd, environment, or limits. A locally fixed script/shell invocation is allowed, and its entire argument vector is part of the local approval.

`timeout_secs` is 1–3600; `max_output_bytes` is 1–8192 total retained bytes, divided between stdout and stderr. Pipes are continuously drained even after the retention budget is reached. Timeouts and finished-parent cleanup kill the supervised process tree. Process output is untrusted text; do not interpret it as HTML or terminal commands.

Get the exact local approval digest:

```sh
9r worker command-profile-digest --config /absolute/worker/config/worker.json --profile identity
```

The canonical SHA256 binds the profile ID, executable, fixed arguments, cwd, environment policy, input policy, timeout, and output bounds. Safe inventory contains the profile ID, digest, parameter mode, limits, concurrency=1, and trust grant; it omits executable paths, arguments, and environment values. It is available as `capabilities_json.command_profiles` in the fleet API. The master resolves digests separately for each target from its active, registered, fresh worker session. A changed approval or stale session cannot silently select another command configuration.

After authenticating as an administrator and obtaining fresh actor-bound MFA assurance, submit this body to `POST /v1/admin/operations/confirm`:

```json
{
  "action": "EXECUTE_COMMAND",
  "workers": ["pc-windows", "pc-linux"],
  "command": {"profile_id": "identity", "arguments": [], "shell_command": null},
  "canary_worker_id": "pc-windows",
  "batch_size": 2,
  "expires_in": 120
}
```

Submit the same body plus the returned `confirmation` to `POST /v1/admin/deployments`. Use `"all":true` instead of `workers` for the enrolled fleet, or use the existing `lan_group` selector. The request must select exactly one selector. Every selected worker must currently advertise the profile. The existing canary, batches, pause threshold, expiry, durable deployment targets, Ed25519 signatures, and replay guards apply. A single target can also use `/v1/admin/workers/{id}/operations` with the same explicitly bound confirmation request.

Poll `GET /v1/admin/deployments/{id}`. Each completed target has a `result` with `profile_id`, `profile_sha256`, `exit_code` (nullable), `timed_out`, `success`, `started_at`, `duration_ms`, `stdout`, `stderr`, individual/combined `truncated` flags, and `trust_grant`. Exit zero without timeout succeeds; nonzero or timeout pauses a rollout according to its failure policy. Results are retained in the durable SQLite operation outbox and PostgreSQL operation events. Known current/enrollment/reconnect tokens, configured integration credentials available to the worker, and approved environment values are redacted before persistence. This is not generic discovery of every secret that the OS account can read.

Fixed profiles reject remote arguments and shell strings. Owners can instead explicitly opt into:

```json
{"mode":"remote_args","max_count":16,"max_arg_bytes":1024,"max_total_bytes":8192}
```

This appends bounded literal arguments to the local fixed argument vector. Or:

```json
{"mode":"shell_command","max_bytes":4096}
```

This appends exactly one bounded `shell_command` string, for an owner-approved interpreter and fixed flags such as `/bin/sh` with `["-c"]`, or PowerShell with `-Command` as the final fixed flag. Choose the platform interpreter's flags deliberately. The master never picks the interpreter. Every supplied argument or shell string is signed. These modes are an intentional **SSH-equivalent remote-execution trust grant under the worker OS identity**. They are not a sandbox and can read files and credentials that identity can access; shell commands can perform any action that identity may perform. Grant them only when that is the intended authority. Their inventory/results explicitly say `worker-user-remote-execution`.

Operation IDs never automatically repeat command side effects after an uncertain outcome. A completed duplicate replays its durable receipt. A crash or disconnect after execution begins but before result persistence has `interrupted_unknown` outcome and `automatic_retry:false`; it requires operator investigation and a deliberately new operation if retry is appropriate. External subprocess side effects do not have an exactly-once guarantee. The WSS session fence rejects late frames, while the same operation ID remains deduplicated across worker restarts.

Endpoint profiles support an optional locally approved persistent `startup` attachment. See [endpoint startup](../docs/worker-endpoint-startup.md) for its executable pin, fixed arguments/environment, digest and readiness contract. This is separate from one-off command fan-out: command completion/timeout cleans up descendants and is not a persistent service installer. Service launch alone does not imply endpoint or GPU readiness. The guided API-profile form does not yet author startup attachments; use its documented advanced signing flow or an existing OS supervisor.

The Windows startup wrapper restarts the exact worker executable after it exits and waits 60 seconds using the absolute SystemRoot PowerShell path. Its logging script checks before each redacted output/retry-status line and continuously rotates at 16 MiB, retaining one previous file. Scheduled Task restart-on-failure protects wrapper failure. Stop the entire task/process tree to intentionally stop the worker; killing only the native child triggers the bounded restart loop. See [Windows setup](../docs/workers/windows.md) for task registration/start and [operations](../docs/operations.md) for recovery.
