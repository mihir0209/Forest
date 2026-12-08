# Forest operational corrections — December 8, 2026

> The current storage and sync handoff is appended below and recorded in
> [Stored models and Windows LAN sync acceptance](deploy/stored-models-acceptance-2026-12-08.md).
> The earlier authenticator enrollment and trial details in this historical section are superseded.
> The owner account now has no enabled or pending authenticator. Enroll your own in Security.

The actual embedded frontend is running at <http://localhost:20127/dashboard>.
Use the normal Providers page's **Forest Cluster** card or the existing sidebar
Cluster link. No synthetic runtime fleet, models or inference output is seeded.

From `/devspace/Projects/Forest`:

```sh
node scripts/cluster-preview.mjs status
node scripts/cluster-preview.mjs credentials
node scripts/cluster-preview.mjs start
```

Read credentials locally; leave email blank for the bootstrap administrator.
Privileged commands, signing, updates and access changes require a current
authenticator code verified in Security; verification lasts five minutes.
The existing private enrollment remains in
`/home/ghostrider/.local/state/forest-windows-acceptance/20261207-172420/admin-mfa.json`.
Import it locally if needed. It was verified in the browser, never reset or
bypassed. The new page explains enrollment, replacement and pending state.

Delivered: real-only model catalogue, exact runtime/upstream provenance and
availability; readable zero-attempt failures; Cluster in Providers; guided
master-signed endpoint/artifact registration; approved custom command fan-out
with canary selection and actual stdout/stderr/exit/timing; clearer MFA and
dashboard-managed Telegram account bindings. Signed JSON import remains an
advanced option. Missing media storage is rejected before job creation or paid
generation, after exact workload validation.

Telegram403 was caused by the missing numeric-ID-to-account binding. The owner
is now actively bound and allowed. The real `@firstforestbot` callback matches,
backlog is zero, and nine recent real webhook requests succeeded, four after
the last denial. A retained Telegram delivery-error timestamp is historical. Send
`/start` and `/status` in the private bot chat. Mutations additionally need
fresh account authorization and a single-use confirmation.

The real working text profile is `cluster/forest-routing-check@1`, pinned to
`cf/@cf/meta/llama-3.1-8b-instruct-fp8-fast`. The master sends the job to a
Windows worker, which calls the user's configured external inference API.
This CPU-only trial does not run that model on a local GPU. The separate
`forest-text@1` upstream `glm-family` returned404; it is not silently replaced.
Embedding `forest-embedding@2` uses `h/Qwen3-Embedding-8B` (4096 dimensions).

Full locked Rust suite: **706 passed, zero failed/ignored** on disposable
PostgreSQL; no Rust changes followed it. Embedded production build: 3,946
verified assets and successful release compilation. Live API and browser
acceptance passed on the restarted binary. The results shortcut uses normal
browser navigation, verified after the final rebuild/restart. Deployment
`1e22f7584d25164e71b8c517d7cd8cb4a3af4bafc3cf48ee` opened through it and
showed PC01/PC02 SUCCEEDED, exit0,8/9ms fixed-command results. The Providers
page is left open with the real Cluster card.

Actual browser PowerShell fan-out
`e2154d3f8702755f3afa95582b44e5276590a5849fb5365c` succeeded on PC01/PC02:
exit0,102/113ms, real host/version/SYSTEM identity output and no stderr.
Browser streaming job `b58e822c4bd72890d484d755d2ac7fabb1a8129a64e2bb3f`
succeeded on PC01: queue295ms, first token611ms, worker inference358ms, four
durable token events. These are sample timings, not throughput benchmarks.
Earlier real reboot/process recovery and gateway modality receipts remain in
the historical December7 report.

Existing trial only: exactly two CPU-only Windows VMs in
`forest-win-20261207-172420`. Full-resource-group deletion remains scheduled
for **December 8, 2026, 03:54:20 IST**, with the active timer rechecked. No
new resources or TTL extension. The local master remains after worker deletion.

Remaining configuration/verification: stable production HTTPS/WSS hostname;
approved media storage for real image/speech delivery; GPU/GGUF/CUDA/ComfyUI
execution; standard-user/GPO startup; upgrades between different binary
versions. No paid video was called. Outbound worker WSS needs no inbound NAT
port. The requested original one-hour cutoff was exceeded.

Preserved dirty changes and staging. No commit/tag, push or cleanup. All four
requested implementation/review agents failed before execution at capacity;
no independent-review approval is claimed. Do not stop the user-acceptance
frontend as a wrapup side effect.

See [current correction report](deploy/operational-corrections-2026-12-08.md),
[root configuration](.env.example), and
[historical real acceptance](deploy/real-windows-acceptance-2026-12-07.md).

## Current stored-model handoff

The real master downloaded the requested Granite repository to PC01, copied it directly to PC02 over pinned private HTTPS, and repeated the provider recipe to a separate PC02 directory. Each copy contains eight files and 1,166,733,480 bytes. Independent inspection matched all 24 file hashes and lengths, local JSON and SQLite, and PostgreSQL receipts.

The command editor is visible in Deployments. Browser-created command deployment `ea215f919843a0c0f25a598524514ae003417bad282ff81d` succeeded on both workers. Local MFA recovery rejects mismatched confirmation, clears active and pending enrollment, revokes sessions, and writes an audit. The owner account has no active or pending authenticator.

The final Rust suite passed 717 tests with zero failures or ignored tests. Embedded UI and Linux/Windows release builds passed. Both workers received the final signed Windows binary, and independent disk hashes matched. The six Windows compiler warnings are recorded in the acceptance report.

The current master remains at <http://localhost:20127/login>. Hard-refresh an old browser tab. Read credentials locally with `node scripts/cluster-preview.mjs credentials`, leave email blank for bootstrap login, and enroll your own authenticator in Security. Use Models for download, sync, and repeat controls. Use Deployments for approved worker commands.

The current group is `forest-sync-win-20261208-002019`, exactly two Windows VMs. Its full-group deletion remains scheduled for **December 8, 2026, 13:50:19 IST**. No further provisioning or TTL extension is authorized by this handoff.

Independent review remains blocked. Initial subagent starts and the final read-only retry failed before execution at model capacity. No independent approval, shipping verdict, inference execution, GPU performance, or media-generation acceptance is claimed.

See [the configuration guide](deploy/stored-models.md), [the detailed acceptance report](deploy/stored-models-acceptance-2026-12-08.md), and [the root environment example](.env.example).
