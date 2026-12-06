# Windows CPU acceptance reproduction

The existing `real_machine_acceptance.py` runs bounded probes against the Rust
master. It uses Python 3.11+ standard library only. The controller supplies the
protected runtime environment and performs enrollment, activation, service,
network, master, database and cloud operations. This runner does not provision
VMs, access SSH, discover credentials, or emulate those operations with fixtures.

Keep the historical `real-machine-results.json` and `real-machine-acceptance.md`
unchanged. Record each authorized trial in a new dated pair, for example
`windows-trial-2026-12-06.json` and `windows-trial-2026-12-06.md`.

## HTTP probes

The controller exports `FOREST_MASTER_URL`, `FOREST_API_KEY`,
`FOREST_ADMIN_TOKEN`, `FOREST_MODEL` and comma-separated
`FOREST_EXPECTED_WORKERS`. `FOREST_MODEL` must be the exact
`cluster/<profile-id>@<version>` identity. Run fixture and external profiles
separately. The evidence label never changes the result of a failed probe.
For this user's explicit scope, external video generation is excluded. Do not
run an external video probe for that scope. Record the exact reporting scope
below; it neither authorizes provider requests nor measures non-execution.

```sh
python3 deploy/real_machine_acceptance.py --evidence-kind fixture --mode smoke
python3 deploy/real_machine_acceptance.py --evidence-kind fixture --mode queue --jobs 6 --require-distribution
python3 deploy/real_machine_acceptance.py --evidence-kind fixture --mode cancel
python3 deploy/real_machine_acceptance.py --evidence-kind external-api --mode modality --modality embedding
python3 deploy/real_machine_acceptance.py --evidence-kind fixture --mode modality --modality image
python3 deploy/real_machine_acceptance.py --evidence-kind fixture --mode modality --modality audio
```

Legacy trials without the video exclusion still require video evidence in both
layers. The video probe remains available for separately authorized trials.

Before each media probe, set `FOREST_FFMPEG` to an absolute path of an approved
local ffmpeg binary and `FOREST_FFMPEG_SHA256` to its independently recorded full
SHA-256. The runner verifies that pin before invoking the decoder without a
shell, with a 30-second timeout and local file/pipe protocols only. It requires
positive decoded frame/time progress, not just a media signature. Image PNG,
speech WAV/MP3 and video MP4 are the deliberately bounded acceptance formats.
The audio request explicitly asks for WAV by default. Use `--audio-format mp3`
for explicit MP3, or `--audio-format default` to omit `response_format` and require
the endpoint's binary MP3 default. Unsupported or mismatched formats fail rather
than silently skip decoding. Generated payloads are temporary and deleted afterward.

For the separately approved audio profile whose exact upstream identity is
`google-tts/en`, the controller sets `FOREST_MODEL=cluster/trial-upstream-audio@1`
and supplies the protected environment and pinned decoder described above:

```sh
python3 deploy/real_machine_acceptance.py --evidence-kind external-api --mode modality --modality audio --audio-format default
python3 deploy/real_machine_acceptance.py --evidence-kind external-api --mode modality --modality audio --audio-format mp3
```

Endpoint profiles require the exact upstream model in `/models` by default.
Only image/audio profiles may explicitly set `"model_discovery":"declared"`
with their one matching generation capability when that API does not catalogue
its generation model. The local profile digest (and signed manifest's
`endpoint_profile.profile_sha256`) binds this approval. Omitted or explicit
`"listed"` preserves the prior canonical digest. Declared discovery still
requires a successful bounded JSON model list; request model identity and
returned model identity checks remain exact. It establishes operator approval,
not successful generation, which requires the separate decoded artifact probe.

Image/video delivery accepts owner-scoped `/v1/media/<asset-id>` references and
the actual master HTTP 307 contract. The `Location` must equal the response JSON
URL and have an exact controller-approved origin from comma-separated
`FOREST_ARTIFACT_ORIGINS`. Delivery uses a separate unauthenticated request;
gateway/admin credentials are never forwarded to storage. A second redirect is
refused. No URL, body, generated content or credential is retained in probe
reports. Artifact reads are capped at 64 MiB, normal API reads at 2 MiB.

Embedding checks require exact model identity and nonempty finite float vectors
within the implemented 8,192-value bound. Video uses HTTP 202 and the exact
`forest-` handle, then bounded polling through queued/processing/completed.
Unknown/failed/cancelled states or changed handle/model fail. Existing text SSE,
nonempty durable replay suffix, cancellation and distribution probes remain.
Media ownership denial against another actor and live service/OS drills are
controller tasks recorded separately; a successful artifact fetch alone does
not establish another actor's denial.

## Redacted controller receipt and report

`windows-trial-receipt.schema.json` is the structural contract. The runner's
`validate_windows_trial_receipt` adds mandatory semantic checks: full binary
hashes/nonzero byte counts, source identity, separate fixture/external API/Rust/
native-service layers, measured database counts, final scoped-group deletion,
and refusal to label any non-PASS real generation result as PASS. Optional live
wrapper hash, startup approval and single-child ownership facts are retained.

Each `checks` item needs `check`, `status`, `evidence_kind`. Status is PASS, FAIL,
UNSUPPORTED or UNVERIFIED. Evidence kinds include fixture, external-api, rust,
windows-service, native-service, native-worker, native-command and live-api.
At least one check must contain a `measured` object with actual nonnegative
integer `jobs`, `attempts`, `events`, `active_leases`, `expired_leases` and
`fenced_sessions` counts queried from the discovered trial PostgreSQL schema.
Do not assume public schema or substitute hardcoded zero counts. Record both
baseline and final snapshots when available, keeping distinct names/timestamps.

The controller receipt contains `source_builds`, `model_discovery`, `checks`,
`probe_runs`, `activation`, `cleanup`, `limitations` and `times`. It must contain
no URLs, IP addresses, raw provider errors or credentials. Provider HTTP 400,
404 or 503 outcomes remain FAIL/UNSUPPORTED for actual generation. A successful
fixture or direct embedding never establishes real image/audio/video generation.
Record preprovision TTL ordering, VM shutdown fallback and final deletion receipts
as measured facts; absence remains an explicit limitation rather than a pass.

Structurally valid incomplete or failed receipts remain reportable. Overall PASS
additionally requires exactly two activated workers, both activation booleans
true, matching `activation.linux_sha256` / `windows_sha256` and build hashes,
and passing named `source_builds.gates` entries (`gate`, `status`) for
`rust_full_suite`, `linux_build`, and `windows_build`. Endpoint receipts need
`modality`, `evidence_kind`, `status` for all five modalities separately in fixture
and external-api layers by default; `probe_runs.recovery` must be nonempty.
Endpoint entries must be objects with one of `text`, `embedding`, `image`,
`video`, `audio`, an evidence kind of `fixture` or `external-api`, and a valid
status. Recovery entries must be objects with a nonempty `check` and valid
status. Optional `real_generation` markers in checks, endpoints or recovery
must use the same status enum; a non-PASS marker cannot accompany status PASS.
Extra redacted evidence fields are preserved.

The only optional scope form is:

```json
{"scope":{"video_generation":"excluded_by_user"}}
```

It removes only the video endpoint-presence requirements in both fixture and
external-api layers. Text, embedding, image and audio, every mandatory check,
activation identity/counts, builds, recovery, TTL, cleanup and timestamps remain
required. The report visibly identifies video as user-excluded and not accepted
or tested by the scoped result. Scoped success does not establish video support
or whole production acceptance. Scope is a reporting declaration, never proof of
authorization or measured zero jobs/requests. No other exclusion is accepted.

Retain historical video evidence. A video endpoint status PASS, FAIL or
UNSUPPORTED conflicts with the exclusion and adds
`scope_video_generation_conflict`; it cannot produce overall PASS. UNVERIFIED
video entries may record non-execution, but keep the aggregate INCOMPLETE.
An excluded trial can pass only with all required facts and no retained
unsuccessful statuses. Never add scope to launder a historical failed trial.

Required passing `checks[].check` identities are `queue_completion`,
`all_expected_workers_execute`, `native_events_replay`, `cancel_running_job`,
`artifact_ownership`, `live_command_fanout`, `live_duplicate_operation_safety`,
`windows_forced_kill_recovery`, `windows_prelogin_reboot`,
`windows_network_reconnect`, `master_restart_inflight_job`,
`postgresql_outage_recovery`, `native_startup_single_child`, and
`generated_log_rotation`. Map an actual measured receipt to an identity only
when it establishes that requirement. Unsupported upstream generation remains
UNSUPPORTED/FAIL; the report lists each missing successful requirement explicitly.

`times.started_at`, `times.completed_at`, and `cleanup.deletion_checked_at` need
timezone-aware ISO timestamps. `cleanup.ttl` needs `ttl_seconds: 18000`, true
`preprovision_deletion_timer_verified` and `vm_shutdown_fallback_verified`,
plus timezone-aware `timer_activated_at` and `provision_started_at` with the timer
active first. Overall aggregation includes every status in `checks`,
`source_builds.gates`, `probe_runs.endpoints` and `probe_runs.recovery`. Any FAIL
produces FAIL, even when another record for the same identity passes. Otherwise
any UNSUPPORTED/UNVERIFIED or missing acceptance fact produces INCOMPLETE.
Malformed records are rejected with fixed redacted reason codes. A successful
retry never erases retained failed evidence. The report prints the recorded worker count,
and describes two Windows workers as the required scope.

Receipt redaction rejects Authorization/Cookie headers, Bearer forms, IPv4/IPv6,
URLs, raw/body/provider-response/stdout/stderr fields, multiline or overlong
strings, and JSON/HTML strings embedded as purported facts. `error`, `reason`,
and `message` fields accept fixed lowercase codes only. Keep HTTP status and
bounded counts instead of arbitrary provider diagnostic prose. Validation errors
never echo rejected values. These restrictions apply recursively to optional
fields too. Async video handles are registered as owned jobs immediately, so
polling timeout or malformed poll results still reach existing cancellation cleanup.

```sh
python3 deploy/real_machine_acceptance.py --mode receipt \
  --receipt /tmp/forest-native-redacted-receipts.json \
  --report-prefix deploy/windows-trial-2026-12-06
python3 -m unittest discover -s deploy -p 'test_real_machine_acceptance.py' -v
```

Receipt assembly requires no deployment credentials. It copies the validated
JSON and renders a report exclusively: existing destination files cause failure.
The CLI prints `VALID` for a valid receipt even when it contains recorded FAIL
results; the generated report separately computes acceptance FAIL/INCOMPLETE/
PASS. A valid document is not a successful native trial. Final evidence also
requires controller confirmation of matching activated binary hashes, service
kill/reboot/reconnect, commands and duplicate safety, nonempty replay, queue
completion on both Windows workers, interruptions, and cleanup. Native GPU,
real GGUF/ComfyUI, CUDA and production storage remain outside this CPU trial.
