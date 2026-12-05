# Forest real-machine acceptance, 2026-12-05

The temporary three-worker trial passed native Windows and Linux bootstrap,
outbound WSS, API-backed text execution, service recovery, and signed command
fan-out. Overall acceptance is **FAIL**. Queue completion, all-worker request
distribution, and in-flight master-restart recovery failed. A text-only image
request was refused with 503 instead of the expected client error. These results
remain production gates even though all 610 Rust tests passed.

This is a record of controller-executed acceptance. The documentation author
reviewed the redacted controller receipts and the complete
[`FOREST_CLUSTER_SPEC.md`](../FOREST_CLUSTER_SPEC.md). The author did not repeat
cloud operations or read private deployment state. The machine-readable record
is [`real-machine-results.json`](real-machine-results.json).

## Trial identity and boundaries

| Item | Recorded value |
| --- | --- |
| Branch | `codex/forest-cluster` |
| Final source | `75c3c4b8`, test-only alignment after runtime implementation `f75da19a` |
| Linux native debug binary SHA-256 | `f7ba22e3ae8639ef9e1d023a9f77f9c7d7a97b3bacf45b61f32e76c3ff039f86` |
| Windows GNU native debug binary SHA-256 | `6633e5f0d40b2eac17cdeb2261003c54ebbbef85fc1f05156c97d62fae90ee0b` |
| Final workers | Three CPU-only Azure VMs, two Windows and one Linux |
| Master and database | Local Rust `9r` master and disposable PostgreSQL |
| Public transport | Temporary verified HTTPS/WSS tunnel to the local master |
| Isolated resource group | `forest-accept-20261205-074513`, 17 resources at final inventory |
| Original five-hour expiry | `2026-12-05T12:45:14Z` |
| Resource-group deletion request | Accepted with exit 0 at `2026-12-05T12:43:25Z` |
| Final resource-group disposition | `exists=false`, checked at `2026-12-05T12:53:31.590737Z` |

The final topology supersedes the initial two-Linux-worker phase. Early
two-worker receipts describe that phase only. All three final native workers
reported CPU-only capacity and zero VRAM. A separately named deterministic
loopback OpenAI-compatible fixture supplied controlled queue, cancellation,
translation, and fault inputs. Fixture results are identified below.

The five-hour deadline was not extended. The controller requested full-group
deletion before expiry. Azure completed asynchronous deletion after the expiry.
The local trial master, temporary TLS transport, and cleanup timers were stopped.
The disposable PostgreSQL instance remained temporarily for final regression
checks. No resource outside the dedicated group was part of this trial.

The progress ledger reports cleanup timers active and a persistent deletion
timer added. Retained redacted receipts do not establish that the full-group
deletion timer was activated **before provisioning**, or that a VM shutdown
fallback was configured. Both requirements remain **UNVERIFIED**. The accepted
deletion request and final `exists=false` receipt establish actual teardown;
they do not establish those earlier safeguards or their ordering.

## Observed results

`PASS` means the named check passed in its stated environment. `FAIL` records an
unmet assertion, including a wrong error status. `UNVERIFIED` means no acceptance
evidence establishes the claim. A passing reconnect check does not make an
interrupted job successful.

| Check | Result | Evidence and limit |
| --- | --- | --- |
| Native final topology | PASS | All three native workers online, two Windows and one Linux, CPU-only, zero VRAM. |
| Selected external API text | PASS | Earlier Linux through-worker nonstream JSON and SSE succeeded for the unchanged selected upstream model and approved response aliases. Three later real-provider jobs also all `SUCCEEDED`. |
| All-three-worker API distribution | FAIL | All three later real-provider jobs executed on Windows worker 1. Successful upstream calls did not meet the all-worker distribution assertion. |
| Fixture compatibility | PASS | Nonstream chat, SSE chat, Anthropic Messages, and Responses through the cluster path. This is fixture evidence. |
| Exact model policy | PASS | Selected requested identity and finite response aliases remained bound to the signed endpoint profile. Restricted-model requests were denied. This asserts API identities, not physical weights. |
| Fixture cancellation | PASS | Cancellation and subsequent slot reuse passed the controller drill. A remote provider's internal computation cancellation remains unverified. |
| SSE event resume | PASS | Durable `Last-Event-ID` replay passed, and a malformed cursor returned 400. |
| Six-job fixture queue | FAIL | The 75-second wait timed out. Eventual outcomes were four successes and two failures, with repeated `INTERRUPTED` attempts. |
| Linux service restart | PASS | systemd recovered after worker `SIGKILL` with a new PID and session. |
| Linux network interruption | PASS | Worker reconnected in 111.5 seconds. Fixture routing succeeded after recovery. |
| Linux reboot | PASS | Worker returned without login in 18.5 seconds. This was CPU/API-backed operation. |
| Native Windows bootstrap | PASS | Both workers initialized under their actual standard, Limited scheduled-task identities. Native DPAPI CurrentUser, private DACL, and profile-digest checks passed. |
| Windows forced-kill restart | PASS | Bounded startup wrapper recovered worker 1 with a new PID and session in 65.376 seconds. |
| Windows network interruption | PASS | Worker 1 reconnected in 85.881 seconds. |
| Windows no-login reboot | PASS | Worker 2 returned in 86.857 seconds after task credential repair. This does not certify every Windows host or CUDA setup. |
| Master restart and session fencing | PASS | All three workers reconnected with new fenced sessions in 23.941 seconds. |
| In-flight fixture job across master restart | FAIL | The job ended `FAILED` after three attempts. Reconnection did not establish successful job recovery. |
| PostgreSQL outage fail-closed | PASS | `/ready` returned 503, and native `9r healthcheck` exited 1. |
| PostgreSQL recovery without master restart | PASS | Master regained readiness and refenced all three workers in 42.461 seconds. A fixture job then succeeded. This is not evidence that every in-flight DB-outage job recovers. |
| Live command fan-out | PASS | Canary Windows worker 1, then a batch of two. All three targets `SUCCEEDED`, exit 0, command durations 1, 14, and 13 ms, under their own worker OS identities. |
| Command authorization negatives | PASS | Fresh TOTP and request-bound confirmation used. Confirmation reuse 400, raw executable 422, unknown profile 400, gateway API key 401. |
| Durable command dedup and uncertain crash outcome | PASS | Focused real subprocess and PostgreSQL tests established completed-receipt replay and refusal to repeat uncertain side effects. This was not live WSS frame replay on the three VMs. |
| Command timeout and descendant cleanup | PASS | Focused tests executed actual subprocesses and checked descendant disappearance. Native fleet timeout coverage remains unverified. |
| Public WSS authentication negatives | PASS | Invalid bearer 401, URL query token 400, unapproved browser Origin 403, and invalid first AUTH closed without AUTH_OK. These were earlier transport-path checks. |
| Other access and destination negatives | PASS | Unauthenticated admin read 401, invalid worker ID denied, gateway key could not enroll. Gateway normalization ignored unknown `base_url` and the fixed fixture answered. Raw job destination override was refused. |
| Text-only image capability error | FAIL | Request was refused without image execution, but returned 503 rather than the expected 4xx. |
| Final Rust suite | PASS | 610 passed, 0 failed, 0 ignored, across 16 test targets with an explicit disposable `TEST_DATABASE_URL`. |

These durations are single recovery or command observations. They are not
throughput benchmarks, latency distributions, or service SLOs. The command
durations exclude rollout admission and network time.

### Failures corrected during the trial

Task Scheduler restart-on-failure alone did not recover a forcibly killed native
worker during a 180-second observation. The bounded Windows startup wrapper now
restarts the exact native child with a 60-second delay. The later 65.376-second
live drill passed. Restart-on-failure still protects the wrapper itself.

The first Windows worker 2 reboot failed with task logon error `0x8007052e`.
Repairing the dedicated trial account's task credentials enabled the later
86.857-second no-login reboot. The task remained Limited and password-backed.
No S4U substitution or administrator worker account was used. The account needed
its exact batch-logon right. DPAPI work ran under the task identity because SSH
key logon did not establish the same CurrentUser DPAPI context.

The first native Windows credential initialization failed because the inherited
ACL persistence requested an unavailable audit privilege. The reviewed repair
persists only the protected DACL while retaining the current owner. Both workers
then passed native initialization. A later SYSTEM attempt to copy the final
artifact into the private worker directory was denied. Copying as the worker
identity succeeded without weakening its ACL.

The first full Rust suite found obsolete assertions for schema version 9 and an
invalid `PC15`, despite the current schema version 12 and approved portable IDs.
The tests-only `75c3c4b8` repair checks the shared schema version and a genuinely
invalid traversal ID. The final suite passed. These corrections do not explain
or waive the live queue and recovery failures.

The controller also found that the master WebSocket receive path rejects a valid
Pong, while the worker ignores Ping and Pong frames. At this report's source
snapshot, a remedy is not recorded as complete. The defect has not been proven
to cause the observed live failures. A later source fix and local regression
would still require a fresh live acceptance run to close those failed gates.

## Reproduce the software and HTTP checks

Record source and artifact identity before a new run:

```sh
git rev-parse HEAD
sha256sum rust/app/target/debug/9r
sha256sum rust/app/target/x86_64-pc-windows-gnu/debug/9r.exe
```

On Windows, inspect the deployed executable with `Get-FileHash -Algorithm SHA256`.
The recorded artifacts are debug Linux and Windows GNU builds. They do not
certify MSVC release packaging or a published signed release.

Run the Rust suite with the URL of an isolated, disposable PostgreSQL database
explicitly supplied for the command. A suite that skips DB test bodies is not
equivalent evidence:

```sh
TEST_DATABASE_URL="$TEST_DATABASE_URL" cargo test --locked --manifest-path rust/app/Cargo.toml
```

The final target counts were library 502, binary 0, dashboard 4, foundations 12,
gateway 15, lifecycle 6, lifecycle transport 2, master 6, OpenAI endpoint 10,
OpenAI scheduler 4, scheduler 8, security 14, worker 22, PostgreSQL live 4, rate
limit 1, and doctests 0. The original and corrected run logs remain in the ignored
SDD workspace. This document and the adjacent JSON preserve the result after
that workspace is removed.

### Use the redacted HTTP replay script

[`real_machine_acceptance.py`](real_machine_acceptance.py) uses the Python standard
library. It verifies TLS, refuses redirects, disables environment proxies, caps
response bytes, uses request timeouts, and polls job states with a monotonic wait
budget. It submits work only to an exact `cluster/model@version` and requests
cancellation only for jobs that it created. It neither provisions resources nor
installs services or triggers faults. Python is an operator-side test dependency,
not the Forest worker runtime.

Provide these exported values through your protected operator environment:

| Variable | Meaning |
| --- | --- |
| `FOREST_MASTER_URL` | Master HTTPS origin, with no credentials, path, query, or fragment. Literal loopback HTTP is allowed for local script tests. |
| `FOREST_API_KEY` | Authorized gateway key for the selected model and native jobs API. |
| `FOREST_ADMIN_TOKEN` | Admin or suitable fleet-reader token used only for the read-only fleet check. |
| `FOREST_MODEL` | Exact approved `cluster/<model_id>@<version>`. |
| `FOREST_EXPECTED_WORKERS` | Comma-separated actual worker IDs, without spaces. |
| `FOREST_ACCEPTANCE_PROMPT` | Optional input. Use a known slow fixture prompt for a running-state cancellation drill. |
| `FOREST_EVIDENCE_DIR` | Private output directory on the operator host. |

Keep credentials out of command arguments, checked-in files, shell tracing, and
screenshots. The script emits fixed check names, statuses, counts, and hashed
model/worker references. It does not retain response bodies, prompts, command
output, tokens, URLs, public addresses, or raw server exception text. This
structural output policy is not a general scrubber for arbitrary uploaded logs.

```sh
umask 077
mkdir -p "$FOREST_EVIDENCE_DIR"
python3 deploy/real_machine_acceptance.py --mode smoke --evidence-kind external-api > "$FOREST_EVIDENCE_DIR/external-smoke.json"
python3 deploy/real_machine_acceptance.py --mode queue --jobs 6 --timeout 75 --require-distribution --evidence-kind external-api > "$FOREST_EVIDENCE_DIR/external-queue.json"
python3 deploy/real_machine_acceptance.py --mode cancel --timeout 75 --evidence-kind fixture > "$FOREST_EVIDENCE_DIR/fixture-cancel.json"
```

Before fixture commands, select the separately registered fixture model in
`FOREST_MODEL`. Do not label a fixture run as `external-api`. Ensure the test
actor's approved concurrent-job quota admits the requested queue depth. A 429 is
a recorded failure, not a reason to bypass policy. For distribution, run enough
concurrent jobs against workers eligible for the same exact identity. A fast
serial workload need not use every worker. The distribution assertion records
what actually happened rather than assuming success from three completed jobs.

`smoke` checks readiness, unauthenticated fleet denial, expected fleet membership,
exact catalogue identity, chat JSON and SSE, Messages, Responses, durable native
event replay, and malformed cursor denial. `queue` reports each terminal-status
count and successful worker references. `cancel` waits until RUNNING, cancels,
waits for CANCELLED, and requires a follow-up success. A follow-up on a different
worker alone does not prove reuse of the same slot.

The SSE check requires exact-model `chat.completion.chunk` objects with valid
choice/delta structures, nonblank text, an explicit `stop` or `length` finish,
and a single final `[DONE]`. Empty JSON, role-only streams, missing model
identity, and missing finishes fail. The native replay check validates positive,
strictly increasing signed-64-bit IDs, explicit recognized event types, and JSON
object data. It requires an initial QUEUED status and a final successful complete
event with a result, chooses a cursor before completion, and requires a nonempty
suffix matching the original IDs, types, and parsed data. The bad-cursor request
must still return 400.

The wait budget applies to polling. Each in-progress HTTP request also has a
bounded socket timeout. The script requests cleanup for its unfinished jobs
after the probe, so total wall time can exceed `--timeout`. Cancellation-request
success is not evidence of completed runtime cleanup or released leases. Inspect
the relevant job attempts and fleet state before accepting those stronger claims.
The script returns 1 on any failed check and 2 on invalid configuration. Its new
live executions are unverified here because the trial was already torn down.

Run its local transport and reporting checks without deployment credentials:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s deploy -p test_real_machine_acceptance.py -v
```

These local tests cover malformed and valid SSE/replay payloads in addition to
transport and reporting checks. They do not rerun the already torn-down Azure
trial or strengthen any historical live result.

### Repeat service and fault drills on an authorized isolated deployment

Record a baseline PID, session, attempts, leases, and readiness before each drill.
After recovery, require a new eligible session, rejected stale frames, a fresh
heartbeat, and an exact-model success. Preserve the failed outcome when only
reconnection succeeds.

For an installed Linux worker, the operator can force-kill its main process:

```sh
sudo systemctl kill --kill-whom=main --signal=SIGKILL "$FOREST_WORKER_UNIT"
sudo systemctl show "$FOREST_WORKER_UNIT" -p MainPID -p NRestarts -p ActiveState
```

Run Linux workers under the unprivileged cgroup unit in
[`systemd/9router-worker.service`](systemd/9router-worker.service). Preserve
`StateDirectoryMode=0700`, `KillMode=control-group`, bounded restart behavior, and
the worker's private state directory. An ordinary Drop handler cannot clean up
after SIGKILL. Network interruption must target only the worker's intended egress
and have a timed rollback independent of the interrupted connection. The trial
used bounded outbound-443 interruption and then checked a new session.

For Windows, inspect the actual task under the dedicated worker account:

```powershell
Get-ScheduledTask -TaskName $env:FOREST_WORKER_TASK | Select-Object TaskName, State, Principal, Triggers
Get-ScheduledTaskInfo -TaskName $env:FOREST_WORKER_TASK
Stop-Process -Id $env:FOREST_WORKER_PID -Force
```

Killing only the native child should exercise the bounded wrapper restart. To
stop the worker intentionally, stop its entire task/process tree. Verify ONSTART,
Limited run level, password-backed logon, private DACLs, and DPAPI under the same
identity. Reboot without signing in, then observe registration and an API-backed
job from another host. CUDA inference requires separate hardware proof.

For a local master managed as a user unit, restart only that unit while a known
slow fixture job is RUNNING:

```sh
systemctl --user restart "$FOREST_MASTER_UNIT"
```

For the disposable database, stop and start its exact test data directory through
the database's normal supervisor. For a directly managed PostgreSQL fixture:

```sh
pg_ctl -D "$FOREST_TEST_PGDATA" -m fast stop
curl --silent --output /dev/null --write-out '%{http_code}\n' "$FOREST_MASTER_URL/ready"
pg_ctl -D "$FOREST_TEST_PGDATA" -l "$FOREST_TEST_PGLOG" start
```

Run native `9r healthcheck` with the same host, port, and database-mode environment
as the master. During outage require readiness 503 and a nonzero probe exit.
After database start, wait for readiness and new worker sessions without restarting
the master. Run a fixture request afterward. An in-flight-job recovery assertion
must independently inspect that job's final status.

## Deployment design supported by these checks

Forest uses one Rust binary for the master and native workers. The master embeds
the Next.js dashboard, persists authority in PostgreSQL, and receives HTTPS API
requests and WSS worker sessions. It does not need a separate Node control plane.
Each worker opens the outbound authenticated WSS connection and runs as its local
standard OS account. The temporary tunnel in this trial carried transport only.

```mermaid
flowchart LR
    Client[API client or embedded dashboard] -->|HTTPS| Master[Stable master DNS and one 9r master]
    Master --> PG[(PostgreSQL)]
    Windows[Windows workers behind NAT] -->|Outbound WSS 443| Master
    Linux[Linux workers behind NAT] -->|Outbound WSS 443| Master
    Windows --> Endpoint[Locally approved API or loopback runtime]
    Linux --> Endpoint
```

The master must have a reachable stable HTTPS/WSS hostname and a valid certificate.
Workers initially learn `wss://<master-host>/ws/v1/workers` through their protected
configuration. A service environment variable `FOREST_CONTROL_URL` overrides that
value at startup and signed reload, using the same strict WSS validation. Install
the override in the actual systemd unit or Scheduled Task environment. An
interactive shell export does not update an already running service.

A master restart behind the same DNS name does not require worker re-enrollment
or an IP baked into each PC. Workers reconnect, and the master fences old sessions.
DNS and TLS provide the stable address, not an automatic discovery protocol.
Workers behind CGNAT need outbound connectivity to the master on TCP 443. The
established WebSocket is bidirectional, so commands return over that connection.
No inbound worker port or hole punching is needed for this architecture. A master
behind an unreachable private network still needs a public reverse proxy or
outbound tunnel with a reachable endpoint.

Keep `DATABASE_URL`, `DATA_DIR`, signing keys, authentication secrets, and gateway
configuration stable across master replacement. Use one PostgreSQL-owning master,
durable database storage, verified remote database TLS, and a persistent data
directory. Store secrets in the host secret manager or a restricted service
environment file. Worker enrollment and endpoint credentials stay protected under
the worker account. Endpoint concurrency remains exactly one per worker. Fleet
parallelism requires multiple healthy eligible workers and still has the failed
live queue/distribution gates above.

See [`master-deployment.md`](master-deployment.md) for the checked-in Render,
Docker, and systemd configuration, and [`worker-runtime.md`](worker-runtime.md)
and [`windows/README.md`](windows/README.md) for worker service contracts. Render
supports public WebSockets but deploys and restarts interrupt sockets. Apply
environment changes through its deploy workflow. A restart can reuse the last
deployed environment. This trial did not deploy the Render blueprint.

Locally approved commands execute under the worker OS identity. Fixed profiles
bind executable paths and inputs. Explicit `remote_args` and `shell_command`
profiles grant SSH-equivalent remote execution under that identity, including
access to files and credentials it can read. They are not secret sandboxes.
Command completion also does not establish readiness of a long-lived endpoint.
Optional endpoint startup-profile attachment remains deferred. See
[`worker-commands.md`](worker-commands.md).

## GGUF engine choice and API scope

Official documentation was reviewed on 2026-12-05. `llama.cpp`'s `llama-server` is
the first native GGUF baseline to evaluate. It directly serves GGUF with CPU/GPU
inference, batching, and documented Chat Completions, Responses, and Embeddings.
That fit does not establish a universal speed winner. No matched engine benchmark
or physical GPU inference ran in this trial.

| Engine | Reason to evaluate | Documented limits relevant to Forest |
| --- | --- | --- |
| [llama-server](https://github.com/ggml-org/llama.cpp/blob/master/tools/server/README.md) | Direct native GGUF baseline, Chat Completions, Responses, Embeddings. | Multimodal input and model-dependent speech do not establish image/video generation routes. |
| [ik_llama-server](https://github.com/ikawrakow/ik_llama.cpp/blob/main/examples/server/README.md) | Alternative quantizations and performance work, with OpenAI-like text APIs. | Validate its exact model, quantization, platform, and supported compute backend. Maintainer speed claims are not matched benchmark evidence. |
| [Ollama](https://docs.ollama.com/api/openai-compatibility) | Local model management and documented OpenAI-compatible routes. | Responses are stateless, without `previous_response_id` or `conversation`. Modality support depends on the model. |
| [vLLM GGUF](https://docs.vllm.ai/en/latest/features/quantization/gguf/) | Serving workloads where its supported format/backend fits. | Its GGUF guide calls support experimental and under-optimized, and documents the separate GGUF plugin. It is not the default GGUF recommendation here. |
| [LocalAI](https://localai.io/docs/models/capabilities/vision/) | Broader text, image, audio, and video backends behind one service. | Different backends/models serve different tasks. Video uses [`/video`](https://localai.io/docs/models/capabilities/vision/video-generation/), not OpenAI `/v1/videos`. |

An engine's broader API does not expand Forest's custom endpoint profile. The
current profile supports chat, optional chat SSE, and the existing Messages and
Responses translators. Images, video, and embeddings are not supported through
that endpoint resource class. Native llama embedding and ComfyUI workflows have
separate contracts and hardware gates.

Compare candidate engines using the same model and quantization, GPU/driver,
offloaded layers, context and KV cache, prompt/output lengths, concurrency, and
warm/cold state. Record time to first token, generation rate, throughput, RAM/VRAM,
and output quality separately. A text GGUF or a successful OpenAI-shaped response
does not prove arbitrary image, video, or speech generation.

Network references are the official [Render WebSocket guide](https://render.com/docs/websocket),
[Render deployment guide](https://render.com/docs/deploys), and
[Cloudflare outbound tunnel architecture](https://developers.cloudflare.com/cloudflare-one/networks/connectors/cloudflare-tunnel/).
The tunnel reference explains outbound connectivity. It does not change Forest
into a Cloudflare Workers control plane.

## Unverified production gates

- RTX 5090/CUDA, real GGUF weights, GPU layer offload, VRAM admission, throughput,
  thermals, and multi-GPU or LAN RPC inference.
- Real ComfyUI image/video generation and actual Cloudinary, S3, or R2 media
  upload and delivery.
- Production Render/VPS service behavior, managed PostgreSQL TLS/backup/restore,
  permanent DNS/proxy/office egress, and a full physical fleet rollout.
- MSVC release execution, signed release publication/install, and hardware
  qualification beyond the temporary Windows GNU debug execution.
- Live fleet command frame replay, uncertain-side-effect recovery, and timeout
  descendant cleanup beyond the actual subprocess/PostgreSQL tests.
- Automatic endpoint startup attachment, which was explicitly deferred.

## Decisions recorded during implementation

The following appendix preserves every `Ruling` in the SDD progress ledger, in
chronological order. Each row states the decision and the consequence if wrong.

| Order | Decision | Consequence if wrong |
| --- | --- | --- |
| 1, initial | Work in the user's existing branch and directory. One implementer owns edits at a time. | Shared-tree edits can collide or include unrelated work. File ownership and scoped commits are required. |
| 2, initial | Latest portable-worker and custom-endpoint requirements supersede the original PC01-PC14/GPU-only scope. Preserve native GPU gates. | Misclassifying endpoint capacity as GPU capacity could admit unsupported workloads. Separate resource classes and negative tests constrain it. |
| 3, initial | User authorized creation, SSH deployment, commands, API calls, and isolated teardown for the bounded trial. | Cloud cost and scope could exceed authorization. The initial two-CPU-VM cost assumption was superseded by decision 9's three-worker topology, within the same original expiry. |
| 4, initial | Controller alone handles secrets and cloud operations. Implementers use redacted evidence. | Broader access increases accidental credential disclosure. Reports and commits must contain no credentials or public trial addresses. |
| 5 | Keep exactly one endpoint attempt per worker, rejecting configured concurrency above one. | Advertising unsupported parallelism could overlap attempts or falsely reserve capacity. Higher per-worker concurrency requires a separate executor change. |
| 6 | Bind a finite response-model alias allowlist while sending the exact selected upstream identity. | Broad aliases could hide substitution. An API identity cannot prove which physical weights a provider used. |
| 7 | Use a separately named loopback fixture for timed drills while preserving the selected external profile. | Fixture success could be mistaken for provider or GPU success. Evidence must retain its fixture label. |
| 8 | Sign local command approval digests and all remote inputs. Explicit flexible modes grant SSH-equivalent authority. | A mutable or unsigned input could bypass owner approval. The granted OS identity can intentionally access its own files and secrets. |
| 9, 09:31Z | Interpret the latest request as three Azure workers, two Windows and one Linux, plus the local master. Keep the same RG and expiry. | This adds one CPU VM for the remainder of the bounded trial. Treating the master as one of the requested workers would fail the named OS counts. |
| 10, 10:50Z | Permit only owned private `/var/lib/<service>` state roots, fixing the documented systemd path mismatch. | An overly broad exception would admit system/shared roots. Ownership, private mode, traversal, and link checks remain required. |
| 11, 11:20Z | Regenerate Task 4's stale two-Linux wording to require the final two-Windows/one-Linux topology. | Using stale requirements would report incomplete topology as complete acceptance. No expiry extension accompanied the correction. |
| 12, final repair | Repair the inherited owning WebSocket/admission paths in one final wave and add actual-master/PostgreSQL/native-worker concurrency and restart regressions. These paths are required for the authorized recovery goal. | A broader local repair could introduce regressions; focused behavior tests and independent scoped review constrain it. No new cloud trial, security relaxation or deadline change is authorized. |
| 13, scoped rereview | Defer the real minor missing nonempty-event and expired-lease assertions at the single-final-wave cap. Qualify both claims as not directly verified and retain all historical production gates. | Automated proof is weaker until a focused test follow-up. No downstream implementation relies on those two claims, and no second source fix wave or new cloud trial is implied. |

Local decisions after those rulings corrected failed setup/test assumptions as
described above. None converts a failed live acceptance assertion into a pass.

## Local runtime repair evidence after the deleted trial

The final repair wave is based on `deb1abc8129dd36efcc7a9f9f7e3c9eec00e71f5`.
It accepts valid WebSocket Pong without renewing application leases, records
fixed safe session/job failure categories, and returns 400 for an existing
model's unsupported workload or capability. Windows startup-log documentation
now describes rotation checks at startup/restart and the deferred continuous
rotation limit.

The following evidence is **local integration evidence**. It uses real
PostgreSQL, master HTTP/WebSocket sockets, in-process native Rust worker
connection loops, and a deterministic HTTP endpoint fixture. It does not run
new OS worker services, execute a Windows binary, perform GPU inference, contact
an external model provider, or create a new cloud trial. The test-only explicit
loopback connection helper leaves production CLI WSS validation intact. No
heartbeat, lease, retry, fencing, approval or native GPU gate was relaxed.

| Local check | Result | Observable evidence |
| --- | --- | --- |
| Pong, heartbeat and fenced work on actual master | PASS | Regression failed before repair, then passed; heartbeat and 302-frame text completion persist on the same registered session after Pong. A replaced session's job frame remains rejected. |
| Three workers, two signed endpoint profiles, six concurrent ~3 s jobs | PASS with evidence limits | Six successes, six attempts, three overlapping fixture requests, all three workers used, exact model results, no unexpected reconnect, one slot per worker. Nonempty contiguous event sequences and zero expired leases are not directly established by this regression; see the scoped-review qualification below. |
| Controlled channel loss | PASS | All three native loops reconnect; subsequent exact-model work completes in one attempt. |
| In-flight master replacement | PASS | Interrupted attempt plus successful retry: exactly two attempts within stored maximum three; success in 23.270 s on the initial full-run receipt. Old lease safety remains intact. |
| Direct jobs and gateway unsupported workloads | PASS | Six image/video/embedding requests return 400; zero jobs/attempts and zero endpoint generation calls before supported text is exercised. |
| Unavailable model and DB ownership loss | PASS | Missing identity and actual isolated PostgreSQL owner-connection loss retain 503; readiness is 503 during recovery; workers recover and supported text succeeds. |
| Safe diagnostic categories | PASS | Actual master distinguishes malformed frame, remote close, application rejection, stale frame and database failure. Native worker distinguishes malformed master output, transport/channel loss and local shutdown. Unsafe peer identifier is omitted. |
| Runtime/provider failure diagnostic | PASS | Every attempt carries fixed `runtime_failed`; all three permitted failure attempts are retained. No fixture credential, endpoint/control URL, body or arbitrary close reason appears in captured diagnostics. |

Validation used the supplied disposable PostgreSQL fixture and isolated schemas.
Every Cargo command ran sequentially with `--locked` and the normal host queue.
The initial full invocation was:

```sh
cargo test --locked --manifest-path rust/app/Cargo.toml -- --test-threads=2
```

It passed 561 tests across its first ten targets. The new runtime target then
reported three passes and one failure **during schema teardown**, after all
fleet completion/recovery assertions had passed. Dropping its isolated schema
deadlocked with a master disconnect query still draining. The test fixture now
waits at most eight seconds for the actual `Cluster` weak reference to become
unupgradeable after joining workers, stopping its listener and cutting channels;
only then does it delete its schema. This changes no production behavior.

The affected target and targets not reached by the initial command were run as:

```sh
cargo test --locked --manifest-path rust/app/Cargo.toml \
  --test forest_runtime_recovery --test forest_scheduler \
  --test forest_security --test forest_worker --test pg_live_bench \
  --test rate_limit_bench -- --test-threads=2
cargo test --locked --manifest-path rust/app/Cargo.toml --doc -- --test-threads=2
```

They passed 53 tests and zero doctests. Combined completed coverage is **614
unique tests passed, zero failed, zero ignored across 17 targets**. This is a
failed initial full invocation followed by a successful affected-target rerun
and continuation; it is not a single clean full-suite invocation. The original
failure receipt remains in the local repair report. The Python acceptance
harness did not change, and its historical twenty-test receipt was not rerun.

The exact runtime/test source set is identified by SHA-256
`f91413b2f45fe6a24054d5cb3f3a1b912b9d8f9ab6877cc05603c165b666f14c`;
the adjacent JSON lists the ordered paths and digest encoding. Final build
receipts are recorded separately below.

These local results leave the historical Azure checks, source snapshot and
binary hashes above unchanged. In particular, the four failed live gates and
all hardware/deployment/timer `UNVERIFIED` outcomes remain open. There is still
no frame trace establishing Pong as the cause of the Azure failures.

Both local build checks passed:

```sh
cargo build --locked --manifest-path rust/app/Cargo.toml --bin 9r
cargo build --locked --manifest-path rust/app/Cargo.toml \
  --target x86_64-pc-windows-gnu --bin 9r \
  --config 'profile.dev.split-debuginfo="off"'
```

The Windows build used process-local `PATH`, target linker, `CC` and `AR` pointing
to the existing `forest-windows-toolchain`. It emitted six pre-existing Windows
unused-import/variable warnings and finished in 41.04 s; the Linux build finished
in 0.11 s. No Rust flags, committed split-debuginfo override or gate bypass was
used. The local Linux SHA-256 is
`3309a638bf2ed88316ce9fb46f00009cb8f4efcf16d07dbd502060bf0391bd66`;
the Windows GNU cross-build SHA-256 is
`4a33791775a9b7736dad65201110affe98ca73c361a990f85ca9af8e134b70d4`.
These artifacts were built from the repair working tree before commit, so
embedded Git metadata may retain the base HEAD. The source-set digest above
identifies the tested source; the original Azure artifact hashes remain in the
historical record. Neither new artifact was deployed to the deleted trial VMs.

### Scoped final review qualification

Independent scoped review of `deb1abc8..260e4b54` found all five final-wave
findings addressed and no new production-code breakage. Its verdicts are
**PASS WITH MINOR EVIDENCE GAP** for spec compliance and **PASS WITH MINOR TEST
ASSERTION ISSUE** for quality. This is not an unqualified clean review or
production acceptance.

One real Minor is retained for a focused test follow-up. In
`rust/app/tests/forest_runtime_recovery.rs:421–432`, event contiguity uses
`seq.iter().all(...)` without requiring a nonempty list; an empty list can pass.
At lines 545–565, the receipt prints `expired_leases=0` without querying or
asserting an expiry count. Therefore this fleet regression does **not** directly
verify either nonempty contiguous durable events or zero expired leases. The
adjacent machine-readable record marks both fields as unverified rather than
retaining unsupported true/zero values. Other assertions establish six successes,
exactly one attempt per job, exact model results, use of all three workers,
no healthy-phase reconnects, overlapping upstream requests and one-slot capacity.

Decision 13 parks this evidence gap at the prescribed single-final-wave cap.
No source change or test rerun followed that review. The historical Azure
failures and separate hardware/deployment gates remain open. The ignored SDD
workspace is retained for the parked follow-up; the branch remains local.

After final verification, the controller stopped only the disposable Forest
PostgreSQL fixture at `/tmp/forest-cluster-pg` (port 55439), using its PostgreSQL
18 `pg_ctl` after checking the exact process command line. The stop succeeded
and a subsequent status check reported no server running. No more test service
is left running for this completed trial.
