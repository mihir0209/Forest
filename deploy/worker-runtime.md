# Native Forest worker runtime

For the installation sequence, start with the [Windows](../docs/workers/windows.md) or [Linux](../docs/workers/linux.md) guide. This page specifies runtime behavior; it is not an automatic inference-engine installer.

`9r worker run --config <root>/config/worker.json` holds the root's exclusive
instance lock, opens the durable operation/attempt journal, and connects to
the configured verified WSS endpoint. Plain WS is available only through the
explicit Rust loopback integration-test entry point, never CLI/configuration.
The enrollment exchange replaces the protected credential atomically before
REGISTER or a subsequent reconnect. Keep configuration and its root private to
the worker account. Windows uses DPAPI CurrentUser without UI prompts. The protected
`control_url` remains the default endpoint. Set `FOREST_CONTROL_URL` in the worker
service environment to override it on each startup and signed runtime reload; the
value passes the same strict WSS checks as the JSON field.

The worker can connect with no runtime installed. It advertises an empty model
list, zero unavailable admission metrics, `runtime_healthy:false`, and nullable
raw telemetry. It cannot accept inference until an approved runtime and exact
model/version are locally pinned, verified and healthy. Signed remote install,
drain/resume, and atomic active-model pointers are supported by the signed
worker lifecycle. See [Signed worker model lifecycle](model-lifecycle.md) for
the master and worker trust, API, and recovery contracts.

## Local pinned inventory

For locally approved API endpoints with a separate non-GPU resource class, see
[OpenAI-compatible endpoint profiles](worker-openai-compatible.md).

After obtaining the approved executable/model through a trusted deployment
process, add a `llama` object to the protected worker configuration:

```json
{
  "executable": "runtimes/llama.cpp/llama-server.exe",
  "sha256": "<approved executable SHA256, 64 lowercase hexadecimal characters>",
  "runtime_version": "<catalogue runtime version>",
  "models": [{
    "model_id": "<catalogue model ID>",
    "version": "<exact catalogue version>",
    "file": "models/<approved file>.gguf",
    "sha256": "<approved GGUF SHA256, 64 lowercase hexadecimal characters>",
    "manifest_sha256": "<catalogue manifest SHA256, 64 lowercase hexadecimal characters>"
  }]
}
```

All paths are relative to the worker root; traversal, symlinks/reparse points,
unknown fields, duplicate model identities and wrong hashes are rejected.
Existing approved executable/model files must be read-only (Unix remove all
write bits; Windows read-only attribute). Missing files permit unhealthy
bootstrap; present files with invalid pins fail explicitly. The model catalogue
must already contain the exact model/version/manifest/runtime identity.
The executable receives only the fixed arguments `-m <absolute model file>
--host 127.0.0.1 --port <configured port> -ngl 99 -c <configured context>
--parallel 1`. No downloaded command line or remote runtime bind is accepted.

Each pinned model may set `"workload":"text"` or `"workload":"embedding"`.
Omission retains the text profile for existing configurations. Signed installed
llama.cpp manifests supply their own workload and must match the configured
runtime version. Incompatible installed runtimes are omitted from inventory.
Embedding manifests require one dedicated GGUF. Their fixed launch appends
`--embedding --pooling mean`; text models retain the arguments above. Other
pooling/runtime/workload combinations and user-supplied runtime flags are
unsupported. Embedding REGISTER records include `workload:embedding`; the
master rejects text-only or incompatible runtime claims for an embedding row.

Embedding attempts POST JSON to the proved loopback `/v1/embeddings`, replacing
any caller model with the exact ID obtained from `/v1/models`. They reuse the
same pinned executable/files, loopback binding, GPU offload/VRAM readiness,
process supervision, cancellation, session, lease and deadline fences as text.
Before publishing healthy/loaded state, an embedding runtime must also complete
a bounded ten-second `/v1/embeddings` readiness probe with valid identity,
usage and a finite pooled vector within the result caps.
They emit `JOB_ACCEPT` and a bounded `JOB_COMPLETE`, with contiguous attempt
sequence numbers and no `TOKEN_BATCH`. Completion rebinds the validated runtime
model ID to `cluster/<model_id>@<version>`; the master validates that identity
again before committing the result. Load/inference milliseconds remain separate
protocol timing metadata. Physical GPU correctness and throughput still require
acceptance on the approved executable/model/GPU combination; loopback fixtures
prove software behavior and deliberately simulated telemetry only.

The embedding request accepts a nonempty string, homogeneous string batch,
nonnegative integer token sequence, or batch of token sequences. Limits are
32 inputs, 32,768 bytes per string, 8,192 tokens per sequence, and 65,536 bytes
for the complete JSON input. Only float encoding is supported. Optional
`dimensions` is a positive integer up to 4,096 and requires exactly that returned
width; this does not project or truncate vectors. The pinned llama.cpp model's
native pooled width must match. Input objects, mixed batches, empty inputs,
unknown options and caller streaming are rejected. A result has one ordered
`object:embedding` vector per input, at most 4,096 finite numbers per vector,
8,192 numbers total and 196,608 JSON bytes. Usage must contain bounded matching
prompt/total counts. Invalid count/index/dimension/identity/usage or oversized
results fail the attempt and cannot become durable successful output.

Readiness requires `/health`, the exact `/v1/models` identity, positive
`offloaded X/Y layers to GPU` output, and an increase in measured GPU VRAM.
The worker fails closed on absent evidence, CPU fallback, wrong models,
timeouts, process exits, OOM/GPU/disk/log failures and idle probe failures.
Model switching first stops the previous idle runtime and reproves readiness.
Only one attempt executes at a time. Cancellation, expiry or disconnect aborts
the HTTP stream and terminates the supervised runtime tree before confirmation
or reconnect. Old journal attempts are observations, never resumable work.

The master heartbeat stays at five seconds on its independent writer. Each
heartbeat carries a bounded `loaded_models` snapshot (zero or one exact
model/version/manifest/runtime identity, with `verified:true` and
`is_loaded:true`). It is published only after readiness proof and cleared on
stop, cancellation, model switch, drop or health failure; unhealthy heartbeats
always carry an empty array. The master must persist that snapshot and use it
for loaded-model eligibility without adjusting reported VRAM. Inference uses
bounded queues, 30 ms/16-chunk SSE batches, bounded total output, and local
deadline/lease enforcement. `TOKEN_BATCH.tokens` contains the original OpenAI
SSE JSON chunks; `JOB_COMPLETE.result` is the assembled OpenAI chat completion
with content, tool calls, finish reason and usage preserved. Completion chunk
count and byte caps are conservative safeguards; exact tokenizer accounting is
also delegated to the pinned llama-server's enforced `max_tokens` and checked
against returned usage. Raw telemetry never substitutes invented GPU capacity.
Runtime logs retain two files per stream, at most 1 MiB each; only normalized
offload evidence and generic redacted/fault messages are retained.

## Linux whole-tree crash boundary

Unix process groups provide normal stop/cancellation/Drop cleanup, but cannot
run cleanup if the worker is SIGKILLed. Deploy Linux workers inside an external
service/cgroup boundary that owns the worker **and every runtime descendant**.
For systemd, an administrator-created unit must use `KillMode=control-group`,
`SendSIGKILL=yes`, a bounded `TimeoutStopSec`, and `Restart=on-failure`; run under
the dedicated unprivileged worker account. For example, adapt these settings
to the approved installation rather than installing them automatically:

The checked-in [worker unit](systemd/9router-worker.service) provides a complete
example with a bounded restart rate and journald log rate. Install and enable it
only through the approved host-management process. The Windows logging wrapper
checks before every redacted output/retry-status line and rotates at 16 MiB,
retaining one previous log file. Native runtime logs have the separate smaller
limits described above. These bounds do not substitute for target-host startup
and crash-recovery acceptance.
Keep `StateDirectoryMode=0700`: systemd otherwise applies its default 0755 on
service startup, which fails the worker's private service-state validation.

```ini
[Service]
Type=simple
User=forest-worker
StateDirectory=forest-worker
StateDirectoryMode=0700
ExecStart=/usr/local/bin/9r worker run --config /var/lib/forest-worker/config/worker.json
KillMode=control-group
SendSIGKILL=yes
TimeoutStopSec=10
Restart=on-failure
RestartSec=5
NoNewPrivileges=yes
```

Do not use `KillMode=process` or assume that a process-group Drop handler covers
worker crashes. Windows uses suspended launch, kill-on-close Job Object
assignment, then resume. Actual Windows/DPAPI/Task Scheduler/reboot and RTX5090
inference/offload validation remain deployment acceptance gates. Local HTTP,
CSV and subprocess fixtures establish behavior, not hardware acceptance.
