# Measured deterministic worker ranking

The master reserves the exact approved `(model_id, model_version, workload)` in
PostgreSQL. Estimates only order otherwise eligible workers; they cannot admit
an offline, stale, drained, unhealthy, unregistered or revoked worker, unverified
inventory, a running deployment, insufficient disk/VRAM or a full slot allocation.
Loaded models use the approved execution VRAM reservation; cold models use the
full model VRAM requirement. The worker row is locked with `FOR UPDATE SKIP
LOCKED` and current eligibility/resources are checked again before the attempt
and lease are committed. Cancellation and expiry retain their existing fences.

Job selection remains priority plus age in minutes, minus the owner's active
job count, then creation time and job ID. Worker estimates do not change that
owner fairness or select another model/version. Worker order is:

1. For image/video, conserve the sole worker currently able to accept text when
   another eligible media worker can take the job.
2. Prefer the already loaded exact model among the remaining choices.
3. Prefer lower predicted completion cost, then lexical worker ID for equal costs.

Text capacity means an online eligible worker with a free slot, sufficient disk
and VRAM for at least one active, verified, nondeprecated text model. The text
model may be installed and cold; if loaded, its execution VRAM profile applies.
Malformed profiles do not establish text readiness. In particular, if PC01 is
the only text-capable worker and currently has the requested media model loaded,
while PC02 can cold-load that media model, media goes to PC02. Conservation takes
precedence over loaded preference in this case. If PC02 is ineligible or locked,
PC01 remains available for media. This is a conservative snapshot preference,
not an irrevocable text quota: concurrent admissions, heartbeat changes and
locked candidates can change availability. The policy does not stall media when
the last text worker is the only lockable eligible choice.

## Measurements, units and bounds

Each worker/model/version/workload uses its **latest 32 successful attempt
completions in the last seven days**, ordered by durable completion event ID.
Failed/interrupted attempts and other identities never contribute. Completions
without a particular timing still consume a place in this window; missing/zero
measurements cannot masquerade as an infinite rate. Values come from validated
`JOB_COMPLETE.timing` in durable `job_events`; see
[the measurement contract](cluster-measurements.md) for boundaries and trust.
Historical preparation includes warm readiness checks, so it is not automatically
a cold model swap measurement. New master RESERVED events add the boolean
`loaded_at_reservation`; only `false` on that attempt establishes a cold
preparation sample. Legacy reservations without this marker cannot supply cold
swap cost, but their valid inference timings remain usable. This metadata is
observational and does not change the worker protocol or completion result.

The prediction is `cold_load_ms + inference_ms + contention_ms`, entirely in
milliseconds. Components are bounded independently:

| Component | Estimate and fallback |
| --- | --- |
| Cold preparation | Largest positive measured cold `load_ms` in the window, clamped to 1,000–3,600,000 ms; 60,000 ms if unavailable. Already loaded exact model: zero. |
| Text inference | Requested output budget × measured milliseconds/token. The rate is `sum(inference_ms) / sum(completion_tokens)` over samples with both positive, equivalent to weighted whole-inference TPS; clamp to 1–10,000 ms/token (1,000–0.1 TPS). Without a rate: 100 ms/token (10 TPS). |
| Output budget | `input.max_completion_tokens`, then `input.max_tokens`; unsigned integer required, default 512. Clamp to 1–8,192 **for prediction only**. This does not truncate or alter the request sent to the runtime. |
| Image/video/embedding inference | Mean of positive measured `inference_ms` for this exact workload; 60,000 ms if unavailable. No token rate is inferred for these workloads. |
| Inference bound | Clamp the resulting inference prediction to 1–3,600,000 ms. |
| Active-slot contention | `inference_ms × live_reserved_slots / remaining_slots`, capped at 3,600,000 ms. Uses only unexpired, unreleased durable leases and is zero for an idle worker. |

The total is at most 10,800,000 ms. SQL numeric arithmetic prevents integer
overflow, and PostgreSQL's transaction timestamp fixes the measurement/lease
window for each reservation. No random tie breaker, worker clock subtraction,
GPU name ranking or fabricated fleet benchmark is used. Sample data is bounded
to 32 per candidate, although locating those rows still depends on database
history size and its existing attempt/event indexes.

## Tradeoffs and operational limits

These are ordering heuristics, not execution deadlines or measured completion
promises. Whole-inference TPS includes prompt/first-token overhead; output length,
prompt/context, batching and image/video dimensions may differ from history.
Contention approximates resource sharing rather than knowing the remaining work
of active jobs; there is no queued job assigned behind an occupied slot. Global
queue priority/aging is handled before worker choice. Loaded preference can
therefore select a slower loaded worker over a faster cold one, and text
conservation can pay a cold-media preparation penalty. The largest observed cold
load and bounded fallbacks avoid treating warm checks, absent usage or zero-ms
fixtures as proof of instant cold execution. They are conservative policy
defaults, not measured hardware results.

Inspect job attempt measurements and RESERVED events when diagnosing a choice.
The local PostgreSQL fixtures prove deterministic ordering, windows, eligibility,
slot conservation and transaction behavior using explicit fixture timings.
Physical GPU/model/office-network throughput and production fleet calibration
remain unverified; collect actual approved hardware completions before tuning
these constants. Changing the sample window, fallbacks or precedence requires
rerunning `forest_scheduler` against disposable PostgreSQL.
