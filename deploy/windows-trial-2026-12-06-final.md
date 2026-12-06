# Windows trial verification, December 6, 2026

**PARTIAL. Not production ready.** This fresh report covers receipt run `20261206-085006` through the final reboot diagnosis at 09:37:02 UTC, local source gates completed at 09:38:24 UTC, and cleanup confirmed at 09:44:17 UTC. Boot recovery fails with Windows logon error 1326 and zero native worker processes. Automatic endpoint-child recovery and the requested PNG contract also fail. Historical reports remain separate.

## Scope and provenance

- Two CPU-only Windows Server 2025 VMs ran native Windows workers. A local Rust master and PostgreSQL coordinated them. Windows 11 RTX 5090 hardware remains unverified. The user excluded a 14-worker acceptance requirement. Deployment count is configurable; behavior beyond two workers is unbenchmarked here.
- The workers exercised a locally approved HTTPS loopback fixture and approved real API integrations. No real GGUF inference, CUDA offload, or ComfyUI execution was established.
- All native master and worker acceptance used `1a5b7591`; the acceptance harness was `4471e429`. The activation check and `source-builds.json` establish this tested version.
- API-key collision fix `f100e17e` passed the recorded local Rust suite with 639 passed, zero failed, and zero ignored, plus Linux and Windows GNU builds. It was not deployed. Its source gates cannot establish the behavior of the running binaries. `final-local-source-builds.json` repeats the older source with a local-only marker.
- Final locally corrected source `80e3b973` passed 640 Rust tests with zero failed and zero ignored, plus Linux and Windows GNU builds. Upload to the second worker timed out after 180 seconds before any remote task stop or binary copy. Neither correction was deployed. The master's and both workers' accepted runtime evidence remains `1a5b7591`. Source review approved the four-commit slice for the specification and approved code quality with a nit; this is source review, not runtime acceptance.
- This report reads approved receipts and design documents only. It runs no tests or provider requests. It excludes credentials, network addresses, integration destinations, provider bodies, command output, and signed URLs.

## Actual checks and results

| Check | Result | Evidence and limit |
| --- | --- | --- |
| Source gates and native activation | PASS, version-limited | Recorded Rust suite and both builds pass for `1a5b7591`; native activation passes. Local suites/builds pass for undeployed `f100e17e` and `80e3b973`. Corrected second-worker activation fails at upload, before remote mutation. |
| Signed profile registration and worker readiness | PASS | Eight profiles registered by native digest; two native workers healthy. The ledger check name says ten, but its recorded count is eight. |
| Initial integration preflight | FAIL, retained | Eight fixture/real text and multimodal check records failed with HTTP 401 or authentication-dependent smoke failures. The supplied test actors did not authenticate correctly. Early 401 negative checks prove authentication rejection only. |
| Corrected actor authentication and text reruns | PASS | Distinct actor credentials authenticate. Both fixture and real API smoke reports pass all ten checks: nonstream text, SSE, message/response translation, durable replay, readiness, identity, access rejection, and cleanup request. |
| Fixture embedding, image, and speech | PASS | All three pass after corrected actor authentication. Image and speech bytes decode; foreign image access returns 404. These are fixture results. |
| Real embedding, image, and speech | PASS with image contract failure | One real image and one real speech generation pass transport, durable delivery, ownership, and decoding checks. Speech is independently decoded as MP3. Embedding also passes. |
| Supplied PNG output contract | FAIL | The supplied image request selected PNG. The decoded 1024-by-1024 result is JPEG. Successful image generation does not satisfy the exact PNG contract. |
| Video exclusion | PASS for exclusion only | The zero-video-job check passes. Video generation was excluded by the user and was not tested. |
| Two-worker distribution and durable events | PASS | Six jobs succeed across two workers with six attempts and nonempty durable event replay. Backpressure is respected. |
| Lease and attempt cleanup | PASS, sampled | Final counters record 36 jobs, 37 attempts, 166 events, four fenced sessions, zero active leases, and zero expired leases. The six-job distribution creates six attempts. A 30.897-second fixture image job succeeds with one attempt, beyond the heartbeat stale window. |
| Text, image, and speech cancellation | PASS | Each cancellation check uses one attempt. This does not prove a remote provider stops computing. |
| Admission and ownership security | PASS, with retained expectation mismatch | Authenticated capability mismatch and caller destination override return 400; foreign job read/events/cancel return 404; forged manifest returns 400; gateway admin access returns 401; disallowed browser origin returns 403. Valid routing remains available afterward. |
| Unknown exact model | FAIL for original expectation; PASS for observed isolation | The original authenticated check expected 4xx but received 503. Preserve that failure. A separate follow-up accepts unavailable-model 503 and proves zero new jobs, with no substitution. |
| Signed command fanout and replay | PASS | Two native workers complete signed, locally approved fixed and explicit remote-execution profiles. Retransmitted operation execution deltas are one per worker. One-use confirmation replay is rejected; retained output is bounded to 4096 bytes. Raw executable choice and unapproved profiles are rejected. |
| Credential protection and startup identity | PASS, scoped | Initialization receipts place both workers under their startup-task identities; integration-key receipts record DPAPI CurrentUser protection. No credential contents were inspected. |
| Supervised endpoint child crash | FAIL, open | `child-restart` exits 1. Automatic contained-child replacement and readiness restoration are not accepted. The locally gated watchdog correction was not deployed and has no accepted live result. |
| Manual recovery after child-crash failure | PASS | Manual task recovery creates a new session, and routing succeeds afterward. Manual recovery does not close the automatic child-restart failure. |
| Abrupt worker exit | PASS on rerun, earlier failure retained | The first worker-kill action exits 1 because its initial readiness wait blocks on the unhealthy first worker after the child-crash failure. The rerun passes automatic native-worker restart after 70.77 seconds, new session, and routing. Job Object descendant cleanup passes. |
| Isolated live wrapper drill | PASS after test correction | An initial wrapper-only test hits a directory-enumeration race during log rename. After a test-only correction, stderr redaction, exit recording, retry, and two bounded logs pass using a 1024-byte limit and one-second retry override. This race is separate from the failed first worker-kill action. |
| Network partition and reconnect | PASS | Program-network loss recovers in 114.417 seconds with a new session, the same single approved child, and successful routing. |
| Master restart and in-flight reconciliation | PASS, scoped | Restart/session fencing and in-flight reconciliation pass in 48.319 seconds with two attempts and two new sessions. Subsequent routing passes. This does not establish every stale-frame or partial-token case. |
| PostgreSQL outage and recovery | PASS, scoped | Readiness returns 503 and the native healthcheck exits 1 during the outage. Recovery without a master restart passes in 62.203 seconds with two new sessions and successful routing. |
| Pre-login reboot and startup task | FAIL, open | Task Scheduler rejects the task-account logon with Win32 error 1326, scheduler value 2147943726. The reboot target has zero native worker processes. This fails no-login recovery before DPAPI loading or inference can be established. |

The append-only check ledger has 78 records: 67 PASS and 11 FAIL. These are cumulative check records, not independent feature coverage. The action ledger has 24 records, including eight nonzero exits. A command exit of zero does not override a failed check inside that action. Successful reruns do not erase earlier failures.

Final durable counters were captured at 09:42:11 UTC and include zero video jobs. Cloud deletion was requested at 09:42:11 UTC and confirmed at 09:44:17 UTC with `exists: false`. At 09:43:11 UTC, all five trial-owned local master, storage, tunnel, and watch units were inactive, and the trial-owned PostgreSQL instance was stopped. The trial is torn down; these results do not describe currently running workers.

## Architecture and approval boundaries

Workers initiate outbound WSS to the master. The intended office deployment therefore needs outbound TLS connectivity and no inbound port on each PC, including behind CGNAT. This VM trial does not verify an office CGNAT network. PostgreSQL holds durable coordination state; generation bytes use the separate authenticated media path rather than worker control frames.

Custom integrations require locally approved profiles whose digests and exact model identities bind to signed catalogue entries. Callers cannot choose a destination or credential. Endpoint capacity is an API identity assertion, not proof of local weights or GPU hardware. Owner-approved startup attaches a fixed pinned executable to a contained process and requires the exact model probe before readiness. A live child process alone is insufficient. Executable pinning does not hash a referenced script's contents.

Signed command fanout uses target-bound approvals, confirmation, session fencing, and durable replay records. Explicit remote-argument or shell profiles grant the worker account's execution authority. They are not a sandbox or proof of exactly-once external side effects. The startup wrapper's native-worker recovery is separate from endpoint-child supervision and from pre-login reboot acceptance.

## Open acceptance gates

1. Repair the credential-backed startup task under the authorized DPAPI identity and rerun logged-out boot. Error 1326 occurs before the native worker starts, so this receipt does not establish a DPAPI defect.
2. Deploy the locally gated endpoint-child correction and rerun automatic replacement and exact readiness recovery. Preserve the current failure until the corrected runtime passes. Reconnect already proves single-child reuse for the prior live version.
3. Resolve the requested PNG versus actual JPEG mismatch. Retain the failed exact-format contract until a verified result satisfies it.
4. Deploy the already authorized, locally gated corrections and verify actor isolation on the exact component binaries. Current accepted runtime evidence remains `1a5b7591`; report any later mixed-version rollout by master and individual worker.
5. Verify production 16-MiB log rotation and unmeasured readiness-loss cases. The isolated wrapper uses test-only limits.
6. Verify the untested Windows 11 GPU capabilities before accepting that deployment: real GGUF/CUDA inference, GPU telemetry and CPU-fallback rejection, genuine ComfyUI image workflow, and no-login GPU readiness. Fourteen-worker verification is not required by the user. Scale beyond two remains unbenchmarked. Video stays excluded unless separately authorized.
7. Verify unmeasured signed model install/resume/hash/atomic-switch/rollback and offline canary reconciliation, stale-frame fencing, disk-full and GPU-OOM behavior, interrupted media upload, sustained concurrent cancellation, production media retention, RBAC/MFA/quotas, dashboard behavior, Telegram controls, and audit completeness. LAN distributed inference remains disabled and unverified.

Evidence comes from the allowlisted check/action ledgers, build receipts including `post-recovery-source-builds.json`, text acceptance receipts, native initialization/protection receipts, command result metadata, long-image result metadata, `final-counters.json`, `final-local-cleanup.json`, and `final-cloud-cleanup.json` in run `20261206-085006`. The controller supplies the failed corrected upload and source-review context. Architecture references are `FOREST_CLUSTER_SPEC.md`, `deploy/worker-openai-compatible.md`, `deploy/worker-commands.md`, and `docs/worker-endpoint-startup.md`. This report does not reuse historical success claims.
