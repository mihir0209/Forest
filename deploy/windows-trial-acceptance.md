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

```sh
python3 deploy/real_machine_acceptance.py --evidence-kind fixture --mode smoke
python3 deploy/real_machine_acceptance.py --evidence-kind fixture --mode queue --jobs 6 --require-distribution
python3 deploy/real_machine_acceptance.py --evidence-kind fixture --mode cancel
python3 deploy/real_machine_acceptance.py --evidence-kind external-api --mode modality --modality embedding
python3 deploy/real_machine_acceptance.py --evidence-kind fixture --mode modality --modality image
python3 deploy/real_machine_acceptance.py --evidence-kind fixture --mode modality --modality video
python3 deploy/real_machine_acceptance.py --evidence-kind fixture --mode modality --modality audio
```

Before each media probe, set `FOREST_FFMPEG` to an absolute path of an approved
local ffmpeg binary and `FOREST_FFMPEG_SHA256` to its independently recorded full
SHA-256. The runner verifies that pin before invoking the decoder without a
shell, with a 30-second timeout and local file/pipe protocols only. It requires
positive decoded frame/time progress, not just a media signature. Image PNG,
speech WAV and video MP4 are the deliberately bounded acceptance formats.
The audio request explicitly asks for WAV; unsupported formats fail rather than
silently skip decoding. Generated payloads are temporary and deleted afterward.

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
and refusal to label failed/unsupported real generation as PASS. Optional live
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
