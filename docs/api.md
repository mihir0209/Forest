# Use Forest client and administration APIs

Point AI clients at `https://forest.example.com/v1`, use a provisioned API key, and select an exact cluster identity such as `cluster/local-text@v1`. The same Rust gateway still supports configured external providers. Explicit cluster requests remain on the selected model/version; they do not silently fall back to a different model or provider.

Examples below assume `FOREST_URL` is the master origin, `FOREST_API_KEY` is a privately supplied client key, and the example identities have been registered and made healthy. These are client-shell variables, not additional master configuration settings. Do not run paid generation merely to check connectivity.

## Discover and choose a model

```sh
curl --fail-with-body "$FOREST_URL/v1/models" \
  --header "Authorization: Bearer $FOREST_API_KEY"
```

`/v1/models` intentionally combines available gateway-provider rows with registered cluster rows, filtered by the caller's policy. `cluster/` is the cluster namespace. A row is not a completed inference test. The dashboard uses `GET /api/cluster/models` with a persisted user session for the cluster-only catalog and availability explanation.

Check **Fleet** for fresh inventory/runtime health, and use **Jobs** to inspect the actual worker/attempt. API-key model/provider/endpoint restrictions still apply to cluster bridges and direct job submission. A forced-model/provider policy cannot be used to bypass an exact cluster selection.

## Send OpenAI-style text

```sh
curl --fail-with-body --no-buffer "$FOREST_URL/v1/chat/completions" \
  --header "Authorization: Bearer $FOREST_API_KEY" \
  --header 'Content-Type: application/json' \
  --header 'Idempotency-Key: client-text-request-001' \
  --data '{"model":"cluster/local-text@v1","messages":[{"role":"user","content":"Reply with one short sentence."}],"max_tokens":64,"stream":true}'
```

Use `stream:false` for a complete JSON result. Streaming also requires the selected runtime/profile's explicit streaming capability. Cluster chat returns `X-Forest-Job-Id`; save it with your request. The worker forwards bounded original OpenAI SSE chunks and the master persists attempt events. A failed job must be inspected, not inferred successful from partial text.

`/v1/messages` and `/v1/responses` translate through the same durable text job path. Minimal request bodies are:

```json
{"model":"cluster/local-text@v1","max_tokens":64,"messages":[{"role":"user","content":"Reply with one short sentence."}]}
```

```json
{"model":"cluster/local-text@v1","input":"Reply with one short sentence.","max_output_tokens":64}
```

Post the first to `/v1/messages` and the second to `/v1/responses`. Gemini content-generation compatibility also uses the same exact text identity where supported by the existing gateway. Protocol translation does not add capabilities an engine lacks.

## Submit a durable job directly

`POST /v1/jobs` returns HTTP 202 and the durable job record, rather than waiting for inference:

```sh
curl --fail-with-body "$FOREST_URL/v1/jobs" \
  --header "Authorization: Bearer $FOREST_API_KEY" \
  --header 'Content-Type: application/json' \
  --header 'Idempotency-Key: client-job-request-001' \
  --data '{"model_id":"local-text","model_version":"v1","workload":"text","deadline_seconds":120,"input":{"messages":[{"role":"user","content":"Reply briefly."}],"max_tokens":64,"stream":true}}'
```

Use `model_id` and **`model_version`** here, not the compatibility route's `model` string. `workload` is `text`, `embedding`, `image`, `video`, or `audio`. `input` must satisfy that runtime's validated request contract. `deadline_seconds` defaults to 300 and accepts 1–3600. Admission checks model identity, capabilities, quotas and media configuration where needed. Worker readiness and capacity determine subsequent scheduling; an accepted job can remain queued until an eligible worker is available or its deadline expires.

An `Idempotency-Key` is nonempty and at most 128 bytes. Repeating the same actor/key and exact request returns the existing job; changing its request conflicts. An API key without an owner binding uses its key identity as owner; an owner-bound key uses that persisted owner reference. Do not switch credentials and assume access to the old owner's job.

Read and cancel with:

```sh
curl --fail-with-body "$FOREST_URL/v1/jobs/JOB_ID" --header "Authorization: Bearer $FOREST_API_KEY"
curl --fail-with-body --request POST "$FOREST_URL/v1/jobs/JOB_ID/cancel" --header "Authorization: Bearer $FOREST_API_KEY"
```

Replace `JOB_ID` with the actual returned ID. `GET /v1/jobs` lists the caller's recent jobs; admins can inspect the fleet's jobs. Cancellation does not authorize another user's job or prove a remote provider stopped billing.

## Resume the event timeline

```sh
curl --fail-with-body --no-buffer "$FOREST_URL/v1/jobs/JOB_ID/events" \
  --header "Authorization: Bearer $FOREST_API_KEY" \
  --header 'Last-Event-ID: DURABLE_EVENT_ID'
```

For the first connection, omit `Last-Event-ID` or use `0`. Save the last received SSE `id:` and reconnect with it. A nonzero cursor must belong to that same authorized job; malformed, negative, unknown or cross-job cursors are rejected. The event stream drains durable terminal events before closing. Replaying stored events resumes observation; it does not resume a dead engine's generation.

Compatibility-route replay uses `X-Forest-Job-Id` with the same exact request, and `Last-Event-ID` for streaming where supported. A cursor without a job ID is rejected. When recovering from a client timeout, inspect the saved job before creating another paid request.

## Other workloads

| Workload | Client endpoint | Required engine/profile |
| --- | --- | --- |
| Embeddings | `POST /v1/embeddings` | Native dedicated GGUF embedding profile or endpoint capability `embedding` |
| Images | `POST /v1/images/generations` | Native approved ComfyUI workflow or `image-generation` endpoint |
| Video | `POST /v1/videos/generations` | Native approved video workflow or compatible `video-generation` endpoint |
| Speech | `POST /v1/audio/speech` | Endpoint capability `audio-speech` |

Example embedding body:

```json
{"model":"cluster/local-embedding@v1","input":["First document","Second document"],"encoding_format":"float"}
```

Only validated finite float vectors are returned. `dimensions` checks the actual returned width; it does not ask Forest to invent, truncate or project embeddings.

Image/video/speech require private S3/R2 media storage on the master and correct capability/profile configuration. The worker validates and uploads actual bytes; WSS carries progress/receipts, not base64 media. Images return durable scoped media references. Cluster video creation returns HTTP 202 and a `forest-` handle; poll `GET /v1/videos/forest-JOB_ID` using the returned handle. Speech returns verified binary audio with its media type; save the response to the chosen file.

`GET /v1/media/ASSET_ID` requires authorized ownership/admin access and returns a short-lived signed delivery URL in JSON. Treat that URL as a temporary capability. Do not store it as a permanent public asset URL. The current cluster endpoint contract supports speech generation, not transcription/translation or video editing/extension. Existing noncluster provider capabilities are independent.

See [endpoint operation contracts](../deploy/worker-openai-compatible.md#explicit-multimodal-operations) and [media storage/verification](../deploy/worker-media.md) for input/output limits and provider compatibility.

## Administration routes

Prefer the dashboard for human administration. It attaches the persisted session, exact origin, CSRF, fresh MFA and operation confirmation as required.

| Flow | Routes |
| --- | --- |
| Readiness | `GET /ready` |
| Read workers | `GET /v1/admin/workers`, `GET /v1/admin/workers/{id}` |
| Enroll/revoke | `POST /v1/admin/workers/enroll`, `POST /v1/admin/workers/{id}/revoke` |
| Read/register models | `GET /v1/admin/models`, `POST /v1/admin/models/guided`; advanced signed input: `POST /v1/admin/models` |
| Signed operations | `POST /v1/admin/operations/confirm`, then `POST /v1/admin/deployments` or `/v1/admin/workers/{id}/operations` |
| Rollout state/control | `GET /v1/admin/deployments`, `GET /v1/admin/deployments/{id}`, POST `/{cancel|resume}/confirm` then matching control endpoint |
| Stored packages | `GET /v1/admin/packages`; POST `/validate`, `/huggingface`, `/download`, `/sync` under that prefix |
| Account/session/MFA | `/api/cluster/auth/*` and `/api/admin/users` |
| Audit | `GET /api/cluster/admin/audit` |
| Worker transport | `GET /ws/v1/workers` WebSocket upgrade |

Fleet reads need an appropriate persisted role. Static automation tokens do not provide fresh user MFA for lifecycle mutations. Cookie-bearing API requests still require browser Origin/CSRF checks even if they also carry a bearer token. Bearer-only machine requests do not need a browser CSRF token. Follow the complete [security](../deploy/cluster-security.md), [lifecycle](../deploy/model-lifecycle.md), and [package](../deploy/stored-models.md) contracts for automation bodies.

## Worker protocol compatibility

The shipped master/worker speak v1 frames with `v`, `type`, `session_id` and RFC3339 `ts`. The actual acceptance frame names are **`JOB_ACCEPT` and `JOB_REJECT`**. The handshake is `AUTH` → `AUTH_OK` → `REGISTER`, followed by five-second `HEARTBEAT`, reconciliation and fenced assignments. Job frames include `JOB_ASSIGN`, `TOKEN_BATCH`, `JOB_PROGRESS`, `JOB_COMPLETE`, `JOB_FAILED`, `JOB_CANCEL`, and `LEASE_RENEW`. Signed lifecycle uses `MODEL_OPERATION`, `OP_PROGRESS` and `OP_RESULT`.

Frames are bounded to 262,144 bytes. Attempts bind job/attempt/lease/session identities and contiguous event sequence numbers. Do not implement an ad hoc worker by treating these names as a complete wire schema; the native worker and [protocol source](../rust/app/src/cluster/protocol.rs) own validation, credential exchange, deadlines, cancellation and replay semantics.
