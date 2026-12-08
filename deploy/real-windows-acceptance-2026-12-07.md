# Real Forest acceptance — December 7, 2026

This report supersedes the synthetic preview handoff in
`telegram-frontend-results-2026-12-07.md`. The delivered runtime is the actual
Rust master, PostgreSQL, and two actual Windows `9r worker` processes. Its
launcher creates no simulated workers, telemetry, model responses, or jobs.
Isolated protocol fixtures remain in the automated test suite.

## Open the dashboard

Open <http://localhost:20127/login> or <http://127.0.0.1:20127/login>.
From `/devspace/Projects/Forest`, retrieve the private login in your terminal:

```sh
node scripts/cluster-preview.mjs credentials
```

Leave email blank for the initial administrator. Administrators land on the
normal 9Router dashboard, with **Cluster** in its existing sidebar and a
**Gateway dashboard** link from the cluster. Operators retain the fleet
landing; ordinary users retain the chat landing.

The private environment is
`/home/ghostrider/.local/state/forest-preview/master.env`. Preserve it when
changing bot settings. Root `.env.example` documents the configuration.
The launcher retains its historical filename; its receipt reports
`mode: real-master`.

Administrator MFA was enabled for the real operational acceptance checks.
Its private enrollment is in
`/home/ghostrider/.local/state/forest-windows-acceptance/20261207-172420/admin-mfa.json`.
Import that secret into your authenticator locally, then verify its code in
**Cluster > Security** before changing the fleet or Telegram allowlist.
Do not paste the enrollment, environment, or login into chat or Git.

## Corrections delivered

- Explicit localhost and 127.0.0.1 origins fix local login while preserving
  hostile-origin rejection and cookie-session CSRF enforcement.
- Cluster uses the normal administrator dashboard shell and sidebar.
- Fleet enrollment returns a protected one-use token. Worker controls select
  the actual worker/action in the signed, MFA-protected deployment wizard.
  Drain, resume, status, restart, update, job submission and cancellation have
  real backend operations.
- Telegram administration lists, adds and revokes multiple numeric IDs, each
  bound to an active administrator/operator account. Mutations require fresh
  persisted-session MFA. Ownership cannot be taken over silently. Revocation
  clears command authority and pending confirmation nonces. Optional env ID
  lists further restrict the dashboard allowlist.
- Removed synthetic runtime enrollment/inventory/jobs and fabricated manifest
  input. Preserved actual accounts, MFA, authentication and audit data.
- Chat displays actual model text directly, keeps technical details
  expandable, and requests streaming when the exact catalogue profile
  supports it. Terminal jobs no longer offer a cancellation action.

## Automated verification

`cargo test --locked --manifest-path rust/app/Cargo.toml -- --test-threads=1`
ran with `TEST_DATABASE_URL` pointing to a separate disposable database in
the owned PostgreSQL container: **704 passed, 0 failed, 0 ignored**.
This includes PostgreSQL lifecycle, routing, quota, security, Telegram,
worker transport, process cleanup, cancellation, signed-operation, path safety
and recovery tests. These automated fixtures are not presented as Azure or
GPU evidence. Serial execution avoids existing process-global fixture races.

The production embedded dashboard/Rust release build passed before live
acceptance. A final rebuild and browser check verify the readable chat change;
their outcome is recorded in the completion receipt below. The Rust source
did not change after its full successful test run.

Real HTTP authentication checks passed on both local origins. Hostile Origin
requests and cookie mutations without CSRF were rejected with 403.

## Actual Windows trial

Resource group: `forest-win-20261207-172420`. Exactly two Windows Server 2025
VMs, `forest-worker-w1` / PC01 and `forest-worker-w2` / PC02, with their disks,
network and public IP resources in that group. No managed identities. The
management NSG permits only the owner's source IP.

Trial creation: December 7, 2026, 22:54:20 IST.
Full resource-group deletion: **December 8, 2026, 03:54:20 IST**
(`2026-12-07T22:24:20Z`). The persistent user timer
`delete-forest-win-20261207-172420.timer` was installed before provisioning and
rechecked active. VM shutdown is an additional fallback; deletion of the
whole group is the cleanup mechanism. No further trial or resource group was
created.

| Actual deployed check | Result |
| --- | --- |
| Both native Windows workers connected over verified outbound WSS | Passed; genuine hostnames, disk, runtime health and sessions |
| Chat Completions JSON and SSE | HTTP 200; actual output, SSE tokens and `[DONE]` |
| Anthropic Messages and Responses JSON | HTTP 200 |
| Embeddings | HTTP 200; actual 4,096-dimensional vector |
| Force routing to PC01, then PC02 by draining the other worker | Passed; persisted attempts identify the expected worker |
| Signed GET_STATUS, DRAIN and RESUME | Succeeded on actual workers |
| Active cancellation | CANCELLED acknowledgement; lease released before expiry |
| Queued cancellation with both workers drained | CANCELLED; zero execution attempts |
| Last-Event-ID resume | Four durable events; replay after first returned the other three without duplicates |
| Master restart | Both workers reconnected with new sessions |
| Signed Windows update canary, PC01 then PC02 | Succeeded; actual same-version binary replacement and reconnection |
| RESTART_AGENT | Succeeded; restarts worker subsystem, not the Windows process |
| PC02 actual VM reboot | Healthy reconnection in approximately 98 seconds; no interactive user session |
| PC01 native worker process killed | Managed launcher recovered a new healthy session in 82,276 ms |
| Final embedded browser submission through PC01 | Actual streaming SUCCEEDED job; queue 234 ms, master time to first token 802 ms, worker inference 403 ms in this sample |

The initial update canary failed because the temporary artifact origin server
had stopped. PC02 stayed pending, demonstrating the canary stop. The signed
bundle verified locally; the artifact origin was restored and a new rollout
succeeded on both workers. The failed deployment remains in history.

The Windows tasks run as SYSTEM in this trial. They have AtStartup triggers,
restart count 999, one-minute restart interval, no execution time limit and
IgnoreNew. Enrollment/provider secrets use DPAPI under that same identity.
Post-reboot inspection verified the running native process, the installed
binary's SHA-256, the boot trigger, SYSTEM principal and absence of an
interactive user. Killing PC01's actual `9r.exe` separately established
launcher recovery after an unexpected process exit.
This establishes SYSTEM startup/DPAPI behavior; standard-user task registration
under the target organization's Group Policy remains a separate deployment
check. It must not be inferred from these SYSTEM tasks.

## Exact models and media limits

The exact model selected in `~/9rcool.py`, `glm-family`, returned upstream
404 `model_not_found`. That failure was recorded. No silent substitution was
made. A distinct, explicitly registered integration,
`cluster/forest-routing-check@1`, targets
`cf/@cf/meta/llama-3.1-8b-instruct-fp8-fast` with its verified response identity.
Choose that exact catalogue entry for the frontend test.

`cluster/forest-embedding@2` targets `h/Qwen3-Embedding-8B`, with the verified
provider response identity `Qwen3-Embedding-8B` pinned explicitly.

No GPU exists on these trial VMs. They validate native workers, approved
endpoint integrations, scheduling, transport and recovery. They do not prove
llama.cpp CUDA offload, GGUF speed, ComfyUI execution, or GPU model switching.

Private S3/R2 media storage is not configured in the user's master environment.
No real image/speech generation was charged merely to reach that missing
delivery dependency. Their signed endpoint profiles exist, but live generated
media delivery is **not verified**. Configure the documented `MEDIA_S3_*`
settings before testing those paths. Media admission currently does not
preflight missing storage before provider execution, so do not submit those
profiles until storage is configured. **No paid video generation was called.**

## Telegram and user acceptance

The real bot is <https://t.me/firstforestbot>. Bot identity checks succeeded,
and its actual webhook is registered to the configured master callback with
no pending/error updates at the probe. The dashboard's **Check bot connection**
also showed this real registered state.

No human Telegram ID has been supplied or fabricated. Access therefore
remains closed. In **Cluster > Security**:

1. Verify your authenticator code.
2. Add your actual numeric Telegram ID, selecting your own Forest account.
   Add other people against their own active administrator/operator accounts.
3. Open the bot privately and send `/start`.
4. Authorize your commands and send the test message from the dashboard.
5. Confirm actual receipt, then try `/status`, `/nodes`, `/models`, `/jobs`.

A registered webhook is not proof that a person received a message. A live
human conversation remains pending that real binding. The available browser
inventory exposes the in-app browser only; the user's logged-in Chrome profile
was not accessible.

For frontend acceptance, use Dashboard > Cluster, inspect PC01/PC02, select
`cluster/forest-routing-check@1` in Chat, submit a short prompt, inspect its
worker attempt, then try Drain and Resume after MFA. Signed Windows updates
are enabled for the trial artifact directory; production should use a stable
trusted release directory in `WORKER_RELEASE_BASE_URL`.

## Deployment and remaining boundaries

Workers initiate outbound WSS on port 443 to the master; CGNAT requires no
worker static IP, port forwarding or inbound hole punching. In production,
deploy `9r serve` and PostgreSQL behind a stable HTTPS/WSS hostname, set its
exact browser origin and secure cookies, and provision that hostname as each
worker's `--control-url`. Temporary tunnels in this trial are transport only;
no Cloudflare Workers application runtime is used.

Private evidence is under
`/home/ghostrider/.local/state/forest-windows-acceptance/20261207-172420/`:
`cargo-test-all.log`, `localhost-auth-results.json`, routing response receipts,
`routing-verified-results.json`, `live-controls-results.json`, signed update
deployment records, `update-reconnect-results.json`, reboot and crash receipts,
and actual resource/timer records. Some private files contain credentials;
do not publish this directory wholesale.

The requested subagent workflow was attempted repeatedly, including the final
review. Agents were rejected before execution by provider capacity/quota.
There is **no successful independent-agent review**. Controller verification
and its observed results are reported explicitly.

Decisions: preserve the existing feature branch, dirty work and staging;
review changes against saved snapshots instead of committing unrelated work;
retain role-specific operator/user landings; retain isolated test fixtures
outside the delivered runtime; continue controller execution when agent
capacity failed. Costs: no clean-checkout or independent-review claim, and
future review must distinguish this correction from the earlier dirty work.

The full multi-phase GPU/media project is not declared production-complete.

## Completion receipt — December 8, 2026, 00:17 IST

The final Next.js production build and embedded asset validation passed with
3,946 assets. A host reboot around 18:28 UTC interrupted the Rust embedding
step and stopped the local master, PostgreSQL and temporary tunnels. The
resumed `cargo build --locked --release --manifest-path rust/app/Cargo.toml`
completed successfully in 3 minutes 7 seconds. The actual master now runs
that rebuilt binary. This interruption contributed to exceeding the requested
one-hour verification cutoff; the cutoff was not met.

PostgreSQL, the master and transport were restored, and the same two Windows
workers were pointed at the restored WSS hostname and restarted. No additional
Azure group or VM was provisioned. The persistent full-group cleanup timer
survived the host reboot and still expires at **03:54:20 IST on December 8**.

The restored transport currently uses
`https://wearing-earrings-preferences-highway.trycloudflare.com` for the
master and
`https://minds-optimum-ordering-condition.trycloudflare.com/release/` for
signed public release artifacts. Earlier temporary URLs in receipts are
historical. These URLs can change after tunnel or host restart; use a stable
HTTPS/WSS hostname for production.

The final browser check signed in at localhost, landed on `/dashboard`,
followed the existing sidebar's **Cluster** link, inspected both real workers,
and submitted a streaming chat request using
`cluster/forest-routing-check@1`. Job
`17426fcfc3838154e960d9020e3302c57172d607ed08a124` succeeded through PC01,
attempt `76b9e0e99a2244caf52d82901c386447e2d73ea43199ca3d`.
The actual visible answer was “This is a real routed request.” Three durable
token events and a completion event were observed. The readable answer was
visible, technical details were collapsed, and no Cancel action remained for
the terminal job. The dashboard remains available for user acceptance at
<http://localhost:20127/cluster/chat>.

The final real Telegram probe identified `@firstforestbot`, confirmed that
the registered webhook matches the restored callback, and reported zero
pending updates and no reported error. Active human bindings remain zero;
human message delivery is not claimed.

At `2026-12-07T18:47:13Z`, `/ready` returned 200, and both PC01 and PC02 were
online, runtime-healthy and not drained, with current heartbeats. The final
private receipts are `build-final-receipt.json`, `browser-job-final.json`,
`telegram-probe-final.json`, `fleet-final-after-host-reboot.json`, and
`acceptance-final-status.json` in the trial evidence directory above.

All independent review attempts failed before execution; the last attempt
also returned a usage-limit error. No independent approval, clean-checkout
verification, new commit or new tag is claimed. Existing dirty work and
staging were preserved, and the SDD snapshots remain available for review.
