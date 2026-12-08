# Connect other engines and run approved commands

Forest supports frameworks beyond native llama.cpp and ComfyUI through locally approved OpenAI-compatible API profiles. It also supports command fan-out under each worker's OS identity. An API profile describes inference; a command profile grants execution authority. Starting a process is not proof that its inference API is ready.

## Connect an existing inference API

The worker may connect to literal loopback HTTP (`127.0.0.1` or `localhost`) or verified HTTPS. Include the API prefix, normally `/v1`, in `base_url`; Forest appends fixed paths such as `/models` and `/chat/completions`. Plain nonloopback HTTP, redirecting endpoints, URL credentials, query strings, and arbitrary per-request URLs/headers are rejected.

1. Configure the actual engine yourself, including its model path, authentication, exact model ID, and startup method. Verify its API contract.
2. In **Security**, verify MFA.
3. In **Models → Register a model or API integration**, choose **OpenAI compatible API / local framework**.
4. Supply a Forest alias/version, workload, API base URL as seen by the worker, exact upstream model ID, protected relative credential-file path, and any explicit response-model aliases.
5. Declare only capabilities the endpoint actually supports. For text, select SSE streaming only if supported. For media returned on other hosts, configure the exact approved HTTPS output origins.
6. Select **Validate, sign and register**, then **Download worker endpoint profile**.
7. Stop each target worker, merge that generated object into its `openai_compatible` array, and preserve every digest/field. Store its credential using the command below under the worker account.
8. Restart the worker and confirm the exact endpoint model becomes healthy and available. Submit a real request for each enabled modality.

```powershell
& 'D:\ForestWorker\bin\9r.exe' worker profile-secret --config 'D:\ForestWorker\config\worker.json' --profile custom-text@v1
```

The command prompts without echoing the key. `--token-stdin` is available for protected automation; never pass the key as an argument. Existing credential files are not overwritten. Windows stores a DPAPI CurrentUser-protected value; Unix requires owned private files. Credentials remain on the worker, not in the downloaded profile or the model manifest.

The generated profile binds its exact URL, identity, aliases, capability order, credential path, and one-slot resource class to the signed Forest manifest. Editing those fields after registration requires a new approved digest/catalog version. Do not simply change the JSON while retaining its old manifest hash. The [endpoint contract](../deploy/worker-openai-compatible.md) describes manual signing and digest calculation.

## Capability mapping

| Capability | Upstream operation | Notes |
| --- | --- | --- |
| `chat` | `/chat/completions` | Exact identity, bounded valid response |
| `chat-stream` | `/chat/completions` SSE | Requires `chat`; no implied streaming support |
| `embedding` | `/embeddings` | Validated float vectors; no synthetic dimensions |
| `image-generation` | `/images/generations` | Verified artifacts delivered through master media storage |
| `video-generation` | `/videos/generations` and `/videos/{id}` | Supported async contract; provider-specific alternatives are not guessed |
| `audio-speech` | `/audio/speech` | Verified binary output; no implied transcription/translation |

Use an API/wrapper that supplies the supported contract. Raw ComfyUI's `/prompt` API is not an OpenAI-compatible generation endpoint. Native ComfyUI uses its dedicated supervisor instead. Merely declaring an endpoint capability cannot make an incompatible framework work.

Endpoint resource capacity is separate from measured native GPU capacity. This is a useful arrangement for CPU engines, locally managed services with custom model directories, or approved HTTPS providers. It establishes API behavior, not where a provider physically runs its weights.

## Let the worker supervise a local API service

An endpoint profile may contain a local `startup` attachment. Forest starts one approved process tree, waits for the exact API model probe, restarts an exited child with bounded backoff, and closes the tree on final worker shutdown. One profile owns the service; other profiles can consume the same API without starting another copy.

Fields are:

| Field | Meaning |
| --- | --- |
| `id` | Unique local startup owner |
| `executable` and `executable_sha256` | Absolute approved executable and actual lowercase SHA-256 |
| `arguments` | Fixed literal argument array |
| `working_directory` | Absolute approved existing directory |
| `environment` | Locally approved `SystemRoot`, `TEMP`, `TMP`, or `COMPUTERNAME` values only |

Inherited environment is cleared; credentials cannot be supplied in startup arguments/environment. Child stdout/stderr is discarded. Create working/temp paths beforehand. If fixed arguments name a script, protect and review that script separately: hashing the interpreter does not pin the script contents.

**This attachment changes the signed endpoint digest.** The current guided registration form does not author startup attachments. Use the advanced [endpoint digest/signing flow](../deploy/worker-openai-compatible.md#bind-the-local-profile-to-a-signed-catalogue-entry) and the [startup contract](worker-endpoint-startup.md) for this configuration, or keep the service under an existing reviewed OS supervisor and use the simpler generated API-only profile.

During reconnect, an owned startup child is reused; final worker shutdown closes it. API readiness is periodically reprobed. A child that remains alive with a broken API is not advertised as healthy. The readiness polling budget is 45 seconds plus any in-progress bounded probe/restart delay; restart backoff is capped at 30 seconds. Windows Job Objects cover abrupt worker termination. Linux still needs a service cgroup for crash cleanup.

If you need llama-server and ComfyUI continuously running independently, install them under deliberately reviewed external supervisors and integrate compatible APIs as appropriate. Forest's native runtime path switches the selected model and does not provide two permanent engine services.

## Approve a command on each machine

Command execution defaults to disabled (`command_profiles: []`). To permit a fixed Windows identity check, merge this object into the worker's local config and restart it:

```json
{
  "command_profiles": [
    {
      "id": "identity",
      "executable": "C:\\Windows\\System32\\whoami.exe",
      "args": [],
      "cwd": null,
      "inherit_env": ["SystemRoot"],
      "env": {},
      "timeout_secs": 10,
      "max_output_bytes": 4096,
      "parameters": {"mode": "fixed"}
    }
  ]
}
```

This is a real command example, not a simulated endpoint. The executable must be absolute. An omitted/null working directory uses the worker root. Forest directly invokes the approved executable; there is no implicit shell parsing or remote choice of executable, cwd, environment, or timeout.

Inspect the approval digest locally when needed:

```powershell
& 'D:\ForestWorker\bin\9r.exe' worker command-profile-digest --config 'D:\ForestWorker\config\worker.json' --profile identity
```

## Enable a command editor deliberately

The owner can choose one of three parameter policies:

| Policy | Remote input | Authority |
| --- | --- | --- |
| `fixed` | None | One complete approved local command |
| `remote_args` | Bounded literal arguments appended to fixed arguments | Can perform whatever the approved program permits with those arguments |
| `shell_command` | One bounded command string appended to fixed interpreter flags | Commands under the worker account; equivalent remote-execution authority to that OS identity |

For an intentionally approved PowerShell command profile, use the absolute PowerShell executable and fixed flags `-NoLogo`, `-NoProfile`, `-NonInteractive`, `-Command`, then a policy such as `{"mode":"shell_command","max_bytes":4096}`. Configure only the environment that this command needs. Such a profile can run commands that the worker account may run; it is not a privilege sandbox. A user-controlled interpreter may read that user's files/secrets.

Keep command timeouts from 1 to 3600 seconds and total retained output from 1 to 8192 bytes. The [command reference](../deploy/worker-commands.md) gives complete policy objects, argument bounds, environment handling, signed requests, and result fields.

## Fan out from the dashboard

1. Verify admin MFA in **Security**.
2. In **Deployments**, choose **Run approved command** and select target machines.
3. Choose a profile shared by the selected workers. The master binds each target's current local profile digest/session separately.
4. Enter one argument per line for `remote_args`, or the command text for `shell_command`. Fixed profiles disable the input box.
5. Choose the canary and batch size. Review the exact operation and select its confirmation checkbox.
6. Run the operation and inspect each target's exit code, stdout/stderr, timeout, duration, and truncation flags.

A command operation is bounded work, not a daemon-install shortcut. At completion/timeout the contained process tree is cleaned up; do not rely on a background child surviving a one-off deployment. Use endpoint startup or an OS service for persistent engines.

Completed duplicate operation IDs replay their durable receipts. If execution began but the connection/process failed before its result was safely persisted, the result can be `interrupted_unknown` with automatic retry disabled. Investigate the machine's actual state before deliberately creating a new operation. External command side effects are not guaranteed exactly once.
