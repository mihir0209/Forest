# Dashboard telemetry and attempt measurements

The Rust master remains the authority. Worker telemetry is a bounded observation,
not proof of GPU eligibility; verified inventory, session/attempt fencing, live
leases and runtime offload gates remain independent. No hardware performance
claim has been established by the local fixture.

## Worker list and detail

`GET /v1/admin/workers` (`workers` array) and `GET /v1/admin/workers/PC01`
retain existing fields and add `inventory` and `active_jobs`. Both require the
existing persisted admin/operator fleet permission. Inventory contains only
currently verified `worker_models` rows; raw `last_error` is excluded. Active jobs
are current-session RESERVED/RUNNING attempts with unexpired unreleased leases;
they include job/attempt identity, model/version, attempt status, lease expiry,
slots and VRAM reservation. Cancellation still appears until acknowledged or
safely expired. Credentials and service configuration are never joined.

REGISTER and HEARTBEAT accept `hostname`, `os_info` (1–256 UTF-8 bytes, no control
characters) and a `telemetry` object (maximum 32 KiB). Its recognized fields are
`gpus` (null or at most 64 entries), `disk_free_bytes`, `ram_total_bytes` and
`ram_available_bytes` (null or nonnegative signed-64-bit integers). GPU entries
carry `name`, `driver_version`, `memory_total_mb`, `memory_used_mb`,
`memory_free_mb` (0–1048576), `temperature_c` (0–200) and
`utilization_percent` (0–100). Name and driver obey the identity text bound.
Known numeric metrics reject wrong types/ranges and available memory above total.
Only recognized telemetry fields are retained in `capabilities_json.telemetry`.
The latest provided snapshot replaces the old telemetry snapshot; null/missing
metrics within it mean unavailable, never zero. Omitting the whole telemetry
object preserves the previous snapshot. `capabilities_json.telemetry_observed_at`
is its master-owned PostgreSQL observation time, independent of later heartbeats.
`gpu_model` mirrors its first GPU or becomes null when the
snapshot has none. Existing flat admission VRAM/disk fields retain their existing
conservative eligibility semantics. Validation and persistence share the guarded
REGISTER/HEARTBEAT transaction: a malformed/fenced frame makes no partial update.

## Job detail

`GET /v1/jobs/{id}` preserves job ownership/RBAC and adds `attempts`, ordered by
`attempt_no`. Each attempt retains its durable identity/status/timestamps and:

| Field | Measurement boundary |
| --- | --- |
| `queue_ms` | Latest durable QUEUED/reset event (initial job creation fallback) to this attempt's RESERVED event, PostgreSQL timestamps only. Missing reservation event → null. |
| `ttft_ms` | This attempt's RESERVED event to its first master-persisted nonempty content/reasoning/tool token event. Role/usage-only batches are excluded; older events without the master marker are unavailable. Null until content arrives. Includes dispatch/load/network/batch latency; this is master-observed TTFT. |
| `worker_timing` | Validated optional JSON from this attempt's durable complete event; null when absent or interrupted. |
| `tps` | Actual runtime `usage.completion_tokens` × 1000 / worker `inference_ms`, only when both exist and duration > 0; otherwise null. Includes prompt/first-token/network overhead and is **whole-inference throughput**, not isolated decode speed. |

Worker `JOB_COMPLETE.timing` has optional integer `load_ms`, `inference_ms`,
`first_token_ms`, `generation_ms` (0–3600000) and `completion_tokens` (0–1048576).
Unknown names, wrong types, out-of-range values, content/generation durations
above inference duration and token-count mismatch with completion usage fail
validation. No worker-supplied rate is accepted. Text runtime uses monotonic
`Instant`: prepare invocation through verified ready state (`load_ms`, including
validation; already-warm preparation may be short), inference invocation through
stream completion (`inference_ms`), first nonempty content/reasoning/tool delta
from invocation (`first_token_ms`), and first-to-last content delta
(`generation_ms`, possibly zero). Tool output requires a nonempty ID, function
name or arguments fragment; index-only/type-only records and empty strings do
not start the first-output observation or extend the last-output observation.
The worker and master use the same predicate. Count comes from the runtime's completion
usage, never HTTP chunks, batches, text length or word counts. Missing usage
stays absent. Media records prepare and inference through artifact production,
excluding upload; it reports no text token count or rate. Durations exceeding the
bound are omitted rather than clipped. Completion result schemas remain unchanged;
timing is a separate frame field. No master timestamp is subtracted from a worker
clock. Values are worker reports, not independently attested hardware measurements.

Retries have distinct attempt IDs and event boundaries; prior tokens, counts or
timing never become a new attempt's measurements. Measurements are observational
and do not alter scheduling eligibility, success, model identity or lease fencing.
The scheduler consumes bounded successful history for ordering only; its
[ranking policy](cluster-scheduling.md) specifies sample windows, conservative
fallbacks, text-capacity conservation and the master-owned cold-reservation marker.
