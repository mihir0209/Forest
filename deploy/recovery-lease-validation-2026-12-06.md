# Worker lease and idle recovery validation, December 6, 2026

**Local source gates pass. Live Windows acceptance remains partial; Forest is not production accepted.** This note records the two local worker recovery corrections after the closed Windows trial. It does not reopen or change that trial's receipts.

## Corrections and source provenance

Task 1, commit `1cf47334133aa5d8093bbfa6505a5f3a7471ac3b`, binds initial worker execution to the durable PostgreSQL lease expiry. Reservation now returns its inserted `resource_leases.expires_at`, and `JOB_ASSIGN` carries it as `lease_expires_at`. The worker maps that absolute time through the authenticated session clock, enforces the existing maximum and job deadline, and fails closed for absent, malformed, expired, or excessive values. It does not create a fresh duration from dispatch time. The task report at `.superpowers/sdd/FOREST_RECOVERY_LEASE_20261206/task-1-report.md` records the tested tree `9c357bcb4567cb46d4b1c8f42b8237c0d28bfad9`, regression design, full evidence, and review.

Task 2, in the following commit, retries failed idle model preparation and idle health loss in the same connected WSS session. Its tested Linux full-suite tree was `2a5e3671972cda9f17bda8d45149948a9eb6a032`; its Windows GNU compile tree was `ea4e951a4e54a7fd82e4fa2b542cde74481a9b0a`. The only source difference between those trees is a Unix-only annotation on a test fixture field. The current report has the exact test-log digests and full limitations. Retry delay starts at one second, doubles to a 30-second cap, and resets after successful readiness. Retry gates require reconciliation, an active exact model, usable resource telemetry, no runtime owner, and no shutdown. Signed operations retain exclusive runtime ownership.

Both changes were verified with behavioral regressions before implementation and passing focused/full tests after implementation. The full locked local suite for Task 1 passed 671 tests. Task 2's fresh PostgreSQL-backed full locked suite passed 677 tests on its pre-review-follow-up tree. Review follow-up added an end-to-end local endpoint health-loss regression: it observes initial healthy readiness, endpoint degradation and an unhealthy heartbeat on the same authenticated WSS session, then restores readiness and verifies the exact model identity. The standalone case passed 1/1, and the focused idle module passed 7/7. The full suite was not rerun for this additional test-only change. The sequential Windows GNU `--no-run` check compiled 16 test executables on the earlier Windows-check tree. It does not run Windows tests or establish runtime acceptance. Task 1's independent review approved spec compliance and quality; its one minor note on expected negative-test log noise was recorded in the SDD ledger. Task 2's independent re-review is pending.

## Closed Windows trial: live outcomes retained

The isolated resource group `forest-win-20261206-085006` was deleted and confirmed absent at `2026-12-06T09:44:17.784848+00:00`. It contained two CPU-only Windows Server 2025 worker VMs and their trial networking; a local Rust master and PostgreSQL coordinated them. The accepted live master/worker binaries were `1a5b7591`; the later local fixes in this note were not deployed. The append-only ledger retains 78 check records: 67 PASS and 11 FAIL. Successful reruns do not remove earlier failures. No video jobs were submitted.

The trial passed text/chat streaming and Messages/Responses translation, API embeddings, API image delivery/decoding, and speech generation with MP3 decoding. The real image response was JPEG despite the supplied PNG request; the exact PNG-format check remains failed. Video generation was excluded and not tested. Six jobs distributed across both workers with durable event replay. Text, image, and speech cancellation checks passed within their observed scope. Worker-initiated WSS operated without inbound worker ports; the office CGNAT path was not tested.

The trial also retained these failures: logged-out startup was rejected by Task Scheduler with Win32 error 1326 and zero worker processes; automatic supervised endpoint-child restart failed; the PNG contract failed; and an unknown-model test expecting 4xx received 503 (a separate check later established that 503 did not create a job or substitute a model). Initial actor-authentication attempts and an initial worker-kill action also failed before successful corrected reruns. These remain in the original [trial report](windows-trial-2026-12-06-final.md) and its JSON companion. The task/account cause of error 1326 is not established. Manual worker recovery and a later native-worker restart do not prove automatic endpoint-child recovery or pre-login startup.

## Acceptance still open

- Deploy and live-test the durable lease and same-session idle-retry fixes on Windows; source tests alone do not establish their live behavior.
- Repair credential-backed logged-out task startup and verify reboot recovery under the intended DPAPI identity.
- Verify automatic endpoint-child restart and readiness restoration on the corrected worker runtime.
- Resolve the requested PNG versus observed JPEG behavior against the real provider while preserving exact output validation.
- Verify Windows 11 GPU telemetry, GGUF/CUDA inference and CPU-fallback rejection, real ComfyUI inference, GPU readiness, and office CGNAT reconnect. CPU-only VMs do not establish these.
- Preserve all other open gates from the closed trial, including signed model download/resume/hash/rollback, canary rollout, disk-full/GPU-OOM behavior, full RBAC/MFA/dashboard/Telegram acceptance, media retention, and broader production recovery drills.

No additional Azure resource group, provider request, or video generation request was made for these local corrections. The old resource group remains deleted; there are no current worker or GPU acceptance claims.
