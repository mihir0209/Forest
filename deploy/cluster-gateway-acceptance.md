# Forest gateway contracts and acceptance

Use the [Task 9 cluster acceptance runbook](cluster-acceptance.md) for the
consolidated deployment and fleet rollout procedure.

The bridge runs inside `9r`, before legacy provider-prefix handling, combos
and token caching. PostgreSQL remains the cluster authority. Automated local
tests use the real router/scheduler, real PostgreSQL, two protocol WebSocket
workers and a loopback llama-compatible HTTP/SSE service. They do not prove
Windows, GPU, production WSS, artifact delivery or pre-login boot acceptance.

## Exact identity and shared policy

Use `cluster/<model_id>@<version>`, matching an approved, non-deprecated
catalogue row and workload. Catalogue-owned bare IDs, missing versions and
deprecated versions fail closed. A catalogue lookup error never falls through
to a legacy provider. The bridge restores original request bytes, headers and
extensions for unowned models and preserves the configured body limit.
Read-only catalogue lookups also work on replicas that do not own the cluster
Master lock; cluster job operations still require current Master ownership.

Authentication requires a valid existing API key, explicit admin token or
validated dashboard JWT. The legacy synthetic dashboard identity is excluded.
API-key owners become `owner:<owner_ref>`; unowned keys use `api-key:<key_id>`.
Cookie mutations require a same-origin `Origin`; cross-origin requests fail.

Compatibility requests and native `POST /v1/jobs` share identity and canonical
model/provider/force/endpoint checks. Native policy uses `/v1/jobs`, so it
cannot bypass a key restricted to another endpoint. Both use the same guarded
PostgreSQL submission transaction. A locked user row serializes owner caps;
an API-key advisory transaction lock serializes `max_concurrent_requests`.
Cancelled jobs retaining live leases still count until cleanup acknowledgement
or safe expiry. Owner policy defaults are `max_concurrent:4`, `daily_jobs:1000`,
bounded to 0..100 and 0..100000 respectively. Zero denies new submissions.

Existing key activation/expiry/request-rate checks and IP/model rate limits
apply. Successful durable completion records returned usage once in the model
TPM limiter; SSE replay does not record it again. The limiter retains its
existing process lifetime. This does not add a billing ledger or reinterpret
legacy token/budget fields. `GET /v1/models` merges approved canonical versions
with providers, preserving headers. Availability reflects session, credential,
inventory, heartbeat, health, disk, slots and VRAM at read time, not a reservation.

## Gemini and native embeddings

Exact Gemini requests use
`POST /v1beta/models/cluster/<model_id>@<version>:generateContent` or
`:streamGenerateContent` (also under `/api`). The path is authoritative over
any body model or stream flag; percent-encoded path identities are decoded
before authorization. Existing Gemini request/response translators preserve
system/content/tools, thought parts, finish reasons and usage. Streaming emits
Gemini `candidates`, `modelVersion` and final `usageMetadata` over SSE, with
durable event cursors. Tool arguments are assembled before emitting a complete
`functionCall`. Successful finish is emitted only after durable completion;
cancellation/error/reset cannot emit a successful STOP. Errors use Gemini's
numeric HTTP code, status and message. `countTokens` is not a cluster execution
action and is rejected explicitly. Legacy Gemini routes retain their existing
provider behavior.

The gateway accepts the existing Bearer/API-key headers and Gemini query-key
authentication for cluster Gemini. Endpoint policy uses the decoded full action
path (or `/v1beta/models/*`), alongside the existing exact model/provider,
owner, quota, rate, origin and CSRF rules. Exact cluster errors never invoke an
external provider. The body cannot override the path to bypass those checks.

`POST /v1/embeddings`, `/embeddings` and `/api/v1/embeddings` route exact cluster
embedding identities through the same guarded durable job path. They return
OpenAI JSON lists and support matching-request owner-scoped job resume. Legacy
embedding models retain the existing handler. See [native worker runtime](worker-runtime.md)
for the dedicated llama.cpp mean-pooling profile, native width and strict
input/result limits. The master validates embedding inputs even for native
`/v1/jobs`, refuses unsupported runtimes and non-embedding inventory claims,
rejects embedding token batches and validates exact identity/result shape
inside the fenced completion transaction. A catalogue entry with an unsupported
embedding runtime is omitted. No software embedding workload is deferred to a
hardware gate; actual pinned model/GPU execution remains an external acceptance
gate.

## Signed execution-memory contract

`manifest_json.execution_vram_mb`, when supplied, is a JSON integer from
**0 through 1,048,576 inclusive**. Negative, fractional, string, boolean, null
and out-of-range values are invalid. Omission differs from null. The signed
canonical manifest binds this field. It describes additional
execution/KV headroom for an already loaded exact identity, not weight size.

Effective loaded reservation is `max(execution_vram_mb,1)` MiB. If absent,
it is `max(min_vram_mb,1)` MiB. Cold admission always reserves
`max(min_vram_mb,1)` MiB. Invalid profiles fail submission, catalogue exposure
and scheduling. Manifest signing applies the same numeric validation.

Loaded eligibility comes from the current registered session's heartbeat:
`loaded_models` is empty or one exact `model_id`, `version`, `manifest_sha256`,
`runtime_version`, `verified:true`, `is_loaded:true` record. It must match active
verified inventory and the approved non-deprecated catalogue. Unhealthy loaded
claims roll back transactionally. Missing snapshots conservatively clear flags.
REGISTER is cold. Disconnect, revocation, recovery, health loss, cleanup failure
or cancellation acknowledgement and expired leases clear eligibility. Cleanup
acknowledgement and expiry require a later healthy heartbeat before readmission.

All live unreleased reservations are subtracted from actual free VRAM, with
capacity checked again under the worker lock. Loaded weights never inflate
telemetry. This can count allocations conservatively twice when live free VRAM
already reflects a lease. The regression covers 28 GiB loaded on a 32 GiB GPU,
4 GiB actual free and a 1 GiB execution reservation, plus zero headroom rejection.

## Text and media contract

Chat, Anthropic Messages and Responses reuse the existing schemas/translators.
The Responses compact endpoint runs the existing compaction before translation.
Worker text input is OpenAI chat JSON with `stream:true`, one completion and
`max_tokens` 1..32768, default 2048. `TOKEN_BATCH.tokens` is the original chunk
array; `JOB_COMPLETE.result` is the assembled OpenAI completion with tools,
finish reason and usage. Client success waits for durable completion. Errors,
cancellation and reset never append a success terminator. Reset emits failure
and `reset` with `discard_partial:true`, then closes the visible response.

Streaming responses include `X-Forest-Job-Id`. Resume with the same normalized
request and that header. `Last-Event-ID` must be an actually emitted
`<durable-row-id>:<translated-subevent-index>`. Actor, request, row and subevent
are validated. Replay reconstructs state and suppresses delivered subevents.
After reset, discard partial content and resume after the reset event.

Images wait for durable completion and use the existing response schema:

```json
{"created":1234567890,"data":[{"url":"/owner-scoped-media-reference","revised_prompt":"optional"}]}
```

`data` must be nonempty and every item needs an HTTPS or root-relative URL.
`b64_json` is rejected. Image `response_format` is absent or `url`. Binary,
raw or image output requested via body/query/Accept, and media `stream:true`,
return 400 explicitly. Workers upload to private S3 or R2 storage through
scoped, expiring grants. The master verifies stored object length, media type,
and SHA-256 before it settles a grant. The bridge fetches no media and requires
no binary/base64 blobs over worker WSS. Legacy media behavior is unchanged.

Video generation/edit/extension validates existing request schemas and stores
`input.operation` as `generations`, `edits` or `extensions`. Submission is 202:

```json
{"id":"forest-<job-id>","object":"video","status":"queued","model":"cluster/<model-id>@<version>","result":null,"error":null}
```

Poll `GET /v1/videos/forest-<job-id>` with the same actor. Status is `queued`,
`processing`, `completed`, `failed` or `cancelled`. `result` and `error` are the
durable worker result/job error. The result contains references, never media
bytes. Other owners receive 404. Submission and polling use `no-store`.
Polling retains the originating generation/edit/extension endpoint permission.

## Local software checks

Use the disposable local database, with local socket permission:

```sh
TEST_DATABASE_URL='postgres://forest@127.0.0.1:55439/postgres?sslmode=disable' cargo test --manifest-path rust/app/Cargo.toml --test forest_gateway --test forest_master -- --test-threads=1
TEST_DATABASE_URL='postgres://forest@127.0.0.1:55439/postgres?sslmode=disable' cargo test --manifest-path rust/app/Cargo.toml -- --test-threads=1
```

Tests create isolated schemas. Missing `TEST_DATABASE_URL` skips database test
bodies, so that run is not phase acceptance. Plaintext fixture exceptions are
loopback-only and do not enable insecure production worker/PG connections.

## Real PC01 + PC02 acceptance: UNVERIFIED

Use a separately approved deployment. Set `FOREST_MASTER_URL`,
`FOREST_API_KEY`, `FOREST_ADMIN_TOKEN`, `FOREST_MODEL_PC01` and
`FOREST_MODEL_PC02` from that deployment. Model variables must contain the
actual distinct approved canonical identities installed on the named workers.
This document does not invent production model names or versions. Keep tokens
in a protected operator environment and redact headers from evidence.

1. Follow `deploy/worker-runtime.md` to pin trusted executable, model, runtime
   and manifest hashes on both PCs. Configure verified WSS on port 443.
   Under each authorized Windows standard worker account, run:

   ```powershell
   $root = Join-Path $env:LOCALAPPDATA 'AI-Cluster'
   nvidia-smi --query-gpu=name,driver_version,memory.total,memory.free --format=csv,noheader,nounits
   & "$root\bin\9r.exe" worker run --config "$root\config\worker.json"
   ```

2. From the authorized operator host, record readiness, exact catalogue and
   current workers. TLS must validate without `-k`:

   ```sh
   curl --fail "$FOREST_MASTER_URL/ready"
   curl --fail -H "Authorization: Bearer $FOREST_API_KEY" "$FOREST_MASTER_URL/v1/models"
   curl --fail -H "Authorization: Bearer $FOREST_ADMIN_TOKEN" "$FOREST_MASTER_URL/v1/admin/workers"
   jq -n --arg model "$FOREST_MODEL_PC01" '{model:$model,stream:true,max_tokens:2048,messages:[{role:"user",content:"Explain this model in detail."}]}' > /tmp/forest-pc01.json
   jq -n --arg model "$FOREST_MODEL_PC02" '{model:$model,stream:true,max_tokens:2048,messages:[{role:"user",content:"Explain this model in detail."}]}' > /tmp/forest-pc02.json
   curl --fail -N -D /tmp/forest-pc01.headers -H "Authorization: Bearer $FOREST_API_KEY" -H 'Content-Type: application/json' --data-binary @/tmp/forest-pc01.json "$FOREST_MASTER_URL/v1/chat/completions" > /tmp/forest-pc01.sse &
   pc01_request=$!
   curl --fail -N -D /tmp/forest-pc02.headers -H "Authorization: Bearer $FOREST_API_KEY" -H 'Content-Type: application/json' --data-binary @/tmp/forest-pc02.json "$FOREST_MASTER_URL/v1/chat/completions" > /tmp/forest-pc02.sse &
   pc02_request=$!
   wait "$pc01_request"
   wait "$pc02_request"
   ```

   Check real GPU offload logs, measured VRAM increase, original exact request
   identity, worker/attempt/lease records and protocol usage/finish events.
   Both models must execute on eligible distinct PCs; no external provider
   request or model substitution is acceptable. Repeat Messages and Responses
   with equivalent inputs. Do not infer GPU offload from a successful HTTP code.

3. During another long request, disconnect after recording its job ID and a
   received event ID, then repeat the same body with `X-Forest-Job-Id` and
   `Last-Event-ID`. Verify no replayed content. Submit owner cancellation:

   ```sh
   curl --fail -X POST -H "Authorization: Bearer $FOREST_API_KEY" "$FOREST_MASTER_URL/v1/jobs/$FOREST_JOB_ID/cancel"
   ```

   Confirm runtime cleanup precedes acknowledgement, leases remain until ACK
   or safe expiry, old frames are fenced, no success follows cancellation and
   the next healthy heartbeat controls readmission. Repeat on both PCs.

## Full PC01–PC14 fleet acceptance: UNVERIFIED

Use the checks below after a separately approved deployment. Repeat each
worker-specific check for every assigned PC01 through PC14. Use the actual
catalogue identity on each worker. Do not substitute provider models or invent
GPU measurements.

1. Record each PC's worker ID, hostname, OS, exact GPU model, driver, total and
   free VRAM, disk space, supported slots, installed runtime version, and
   configured model identity. Record `/ready`, `/v1/models`, and the admin
   workers view through verified HTTPS without disabling certificate checks.
2. Confirm that each heartbeat persists current inventory, capabilities,
   online or stale state, active leases, and actual telemetry. Verify that the
   master removes expired workers from admission and does not claim unavailable
   measurements as zero or infer GPU readiness from a worker-supplied flag.
3. Submit one small text job to each eligible exact model identity. Record the
   job and attempt IDs, assigned worker, lease, first output, usage, completion,
   and measured worker timings. Verify that the model identity stays exact.
4. Submit concurrent jobs to two different eligible PCs, then cancel one while
   it is running. Check the persisted cancellation acknowledgement or lease
   expiry, process-tree cleanup, stale-frame rejection, and a healthy heartbeat
   before readmission.
5. Run one real image and one real video job on eligible workers. Verify each
   worker's upload hash and byte count, the master's private object verification,
   owner-scoped media delivery, and rejection of another owner's access. Do not
   use the browser fixture grant as evidence for production uploads.
6. Drain one idle worker and confirm that scheduling excludes it. Resume it with
   fresh MFA, then check that it re-enters admission only after a healthy
   heartbeat and exact loaded-model proof.
7. Restart the master while PostgreSQL remains available. Require one current
   PostgreSQL owner, durable job and event history, current worker sessions, and
   no overlapping live leases.

This acceptance remains unverified until an operator records the results on the
actual PCs, GPUs, storage service, and deployment. Local Rust, UI, and browser
fixtures do not prove physical fleet behavior.

## Pre-login and master restart acceptance: UNVERIFIED

Only an authorized Windows operator should install/startup tasks or reboot.
This implementation session performs neither. Under the dedicated standard
account, the documented installer prompts for that account's credentials:

```powershell
$root = Join-Path $env:LOCALAPPDATA 'AI-Cluster'
& "$root\bin\9r.exe" worker install-service --config "$root\config\worker.json"
Get-ScheduledTask -TaskName 'AI-Cluster-PC01' | Select-Object TaskName,State,Triggers,Principal
```

Require an ONSTART trigger, no highest privilege, password-backed standard
account and no S4U substitution. Have the authorized operator reboot to the
sign-in screen without logging in. From another host verify PC01 registers,
DPAPI decrypts under the task identity, and the exact model performs proven GPU
inference. Repeat for every PC assigned a production worker. A successful
manual logged-in run does not pass.

Restart only the approved Master container through its normal deployment
mechanism, retaining PostgreSQL. For a Docker deployment whose container is
named `forest-master`, the operator's command is `docker restart forest-master`.
Observe 503 while ownership recovers, then readiness, WSS reconnect with current
sessions, cold inventory until fresh loaded proof, durable job/reset replay,
no duplicate completion and no overlapping resource leases. Repeat requests
for both exact identities. Production proxy/WSS trust and actual restart
recovery remain unverified until this evidence is collected.

Real ComfyUI inference, uploads, and owner-scoped artifact downloads remain
unverified on the target fleet. Local media fixtures prove JSON handling,
settlement, authorization, signed delivery, and browser decoding. They do not
prove a real worker upload or production S3/R2 transport.
