# Forest operational corrections — December 8, 2026

This report covers the user's Telegram, model inventory, command deployment,
authenticator and guided registration complaints. It supersedes the relevant
UI and Telegram status in the December 7 handoff. Earlier real Windows
inference/recovery receipts remain valid historical evidence, rather than proof
that an unavailable model or untested GPU integration works.

## Diagnoses and delivered changes

- The reported Telegram403 was an authorization denial: the numeric ID in
  the environment had no database link to an active Forest account. The actual
  callback matched the current tunnel. The real owner ID was linked through
  the fresh-MFA admin API. The dashboard now distinguishes that account link
  from the optional environment allowlist and dates Telegram's retained error
  history separately from its current backlog.
- The eight unconfigured gateway models were fallback catalogue entries. The
  empty-provider fallback is removed. Configured active legacy providers keep
  their existing routes and catalogue behavior. Cluster entries remain real
  signed registrations, with availability shown separately.
- Failed job `9f9bce52fd3a06af3c9e308110571d808e554214af9ec4da`
  expired with **zero attempts**. No worker had verified its exact
  `forest-text@1` integration; its requested upstream `glm-family` returned404
  during the earlier direct check. The job page now explains that no inference
  ran. Unavailable versions are disabled in the playground.
- Ordinary **Providers** now includes a Forest Cluster card with real worker
  and model status and links to fleet, models, chat and commands. The model
  catalogue/playground shows the runtime, exact upstream identifier, verified
  installations and availability reason.
- **Deployments** now exposes real approved-command selection, worker
  selection, custom arguments or command text where the local profile permits
  it, canary fan-out and bounded per-worker stdout/stderr/exit/timing results.
  Profile/session changes clear the operator's review. The trial workers
  explicitly approve fixed identity and PowerShell command profiles. Commands
  run as the worker account (SYSTEM on these trial VMs).
- Authenticator pages now explain their purpose, enabled/pending state, fresh
  verification window and replacement sequence. Replacing an enabled
  authenticator still requires its current code; the server now returns an
  actionable error rather than the generic400. No authenticator was reset or
  bypassed for this correction.
- **Models** now has guided API integration and GGUF/ComfyUI artifact forms.
  The master validates and signs canonical manifests using its private key;
  persisted admin identity and fresh MFA are rechecked transactionally. The
  generated endpoint profile can be downloaded for the worker's local
  `openai_compatible` configuration. API credentials and executable startup
  approval remain local to workers. Advanced signed JSON import remains
  collapsed for existing automation.
- Media requests fail admission before job creation when approved delivery
  storage is missing. Exact model/workload validation runs first so an
  incompatible request still receives400. This prevents paying for generation
  that cannot be delivered. No video generation was called.

## Real custom-command proof

Two actual canary deployments completed successfully on both existing Windows
workers before the final UI rebuild:

| Local approved profile | PC01 | PC02 | Deployment |
| --- | --- | --- | --- |
| `worker-identity` | exit0,12ms | exit0,13ms | `a1f008c66534a8c9d6ad127779a13d0821736709b4eef000` |
| `windows-powershell` | exit0,131ms | exit0,146ms | `71810ba2ed378922ecfabf06eff53bd15853d8f2bb7d670f` |

Both fan-outs took about two seconds end to end. Their durable real results
are visible in deployment history. Raw acceptance evidence is private under
`/home/ghostrider/.local/state/forest-windows-acceptance/20261207-172420/`.

## User acceptance

The existing frontend address is `http://localhost:20127/login`. Obtain the
private login locally from `/devspace/Projects/Forest`:

```sh
node scripts/cluster-preview.mjs credentials
```

Leave email blank for the initial administrator. Use Providers to open
Cluster, then Models to inspect exact upstreams. The working text integration
is `cluster/forest-routing-check@1`, explicitly pinned to
`cf/@cf/meta/llama-3.1-8b-instruct-fp8-fast`; this is a distinct registration,
not a substitution for `glm-family`. The verified embedding integration is
`cluster/forest-embedding@2` → `h/Qwen3-Embedding-8B`.

Administrator MFA was enabled during the earlier acceptance. Its original
private enrollment is in
`/home/ghostrider/.local/state/forest-windows-acceptance/20261207-172420/admin-mfa.json`.
Import its secret locally into a six-digit,30-second TOTP authenticator, then
verify a current code in Security. Do not publish that file. Sensitive
operations are enabled for five minutes in the verified browser session.

Send `/start` and `/status` privately to `@firstforestbot`. Read commands need
an active allowlisted account link. Mutating Telegram commands additionally
need the account's fresh authorization and a single-use confirmation.

Only the already authorized two CPU-only Windows VMs are used. The unchanged
resource-group deletion time is **December 8, 2026, 03:54:20 IST**. No new trial,
resource group, VM or TTL extension was created. After deletion the master
remains available but those workers become offline.

## Remaining boundaries

Real image/speech delivery requires approved S3/R2 media storage. GPU offload,
GGUF performance, ComfyUI execution, standard-user/GPO boot and actual upgrades
between different binary versions remain unverified. Production needs a
stable public HTTPS/WSS hostname; workers use outbound WSS and require no
inbound NAT port. A renewed trial tunnel must be configured consistently on
the master, worker connection settings and Telegram webhook.

All four implementation/review agent dispatches failed at capacity before
execution. Controller verification is recorded; no independent review is
claimed. No staging, commits, pushes or unrelated cleanup were performed.

## Final verification receipt

The complete command
`cargo test --locked --manifest-path rust/app/Cargo.toml -- --test-threads=1`
passed with the private disposable PostgreSQL test database:
**706 passed, zero failed, zero ignored**, across 17 result sections including
empty binary/doc suites. Log: `corrections-cargo-test-admission.log` in the
private acceptance directory. The preceding failed runs are retained: an
overly exact health-probe count was corrected without weakening backoff and
same-session recovery checks; the admission-order regression was fixed in
production code, preserving the existing wrong-workload400 assertion.

The production embedded build succeeded: 3,946 verified assets, nine cluster
routes and 27 referenced scripts/styles, followed by a successful locked Rust
release build. The actual master was restarted with the retained private
environment and database. Both workers reconnected online and runtime-healthy.

The final live API receipt (`corrections-final-live.json`, private) confirms:

- `/ready` succeeds; both real Windows workers advertise their approved profiles.
- `/v1/models` has exactly the six real cluster registrations in this currently
  unconfigured-legacy-provider deployment. Two are available; each unavailable
  registration exposes its actual reason and exact upstream identity.
- The reported failed job still has zero attempts; no history was fabricated.
- Direct and gateway image requests return actionable503 before inserting any
  job; zero generation calls were made.
- Unassured authenticator replacement returns the current-code instruction.
- Guided registration reuses the existing exact working manifest and returns
  its worker endpoint profile without changing the signed identity.
- The real bot callback matches, pending updates are zero and the owner has
  one active allowed account binding. The last-hour audit contains nine
  successful real webhook requests, four after the last denied request. Telegram's
  retained delivery-error timestamp is historical, not a current backlog.

An additional durable Telegram check at20:24UTC found eight successful
`telegram.read` command audits and ten `telegram.message` outbox entries marked
dispatched, with none pending (`corrections-telegram-durable.json`, private).
This proves the master processed real read commands and Telegram's send API
accepted the queued messages; it does not substitute for the user confirming
what is visible in their private Telegram app.

Browser acceptance on that embedded build verified the ordinary Providers card
(two healthy workers, two available of six registered versions), the guided
registration form, exact provenance and unavailability reasons, the original
zero-attempt failure explanation, the real Telegram probe, and successful
verification of the existing authenticator. No authenticator was replaced.

An actual PowerShell command was submitted through the new deployment form to
PC01 and PC02, canary first. Deployment
`e2154d3f8702755f3afa95582b44e5276590a5849fb5365c` succeeded: exit0 on both,
102ms and113ms respectively. Real stdout showed each host's PowerShell
version, hostname and worker identity (`NT AUTHORITY\SYSTEM`); stderr was empty.
The persisted results were opened from deployment history. The newly created
results shortcut now uses normal browser navigation. After the final embedded
rebuild/restart, deployment `1e22f7584d25164e71b8c517d7cd8cb4a3af4bafc3cf48ee`
was opened through that shortcut using keyboard activation. Both workers
showed SUCCEEDED: the real fixed identity command, exit0, 8ms and9ms, and
SYSTEM identity output. Pointer automation had clicked the blank center of
the multi-line link's bounding rectangle at the narrow browser width; that
failure alone did not establish a Next.js navigation defect. No broader
navigation changes were made. The final Providers page was left open with
two healthy workers and two available of six registered model versions.

Browser chat job `b58e822c4bd72890d484d755d2ac7fabb1a8129a64e2bb3f` succeeded
through PC01 and displayed the actual streamed answer: queue295ms, observed
first token611ms, worker inference358ms, four durable token events, final
cursor155. These are single-request timings, not throughput benchmarks.
No browser console errors were recorded. The sanitized browser receipt is
`corrections-browser-live.json` in the private acceptance directory.
