# Documentation scope and operational limits

These guides were checked against Forest source revision `0c114b05`, integrated into the documentation branch at `a68df154259e0ff3b70638f906c2d44ae7cd02bc` on 2026-12-08. They document implemented behavior and intentionally distinguish installation steps, configuration, readiness and actual inference. Changes in another branch or a newer binary require the matching source/acceptance review.

## Current documentation

The [Forest index](README.md) is the operator entry point. It covers the single master, Windows/Linux enrollment and supervision, llama.cpp, ComfyUI, external frameworks, models/storage/catalogs, download/repeat/LAN sync, commands, updates/recovery, accounts/MFA/Telegram, API clients, scripts and developer checks.

`README.md`, `DOCKER.md`, `docs/ARCHITECTURE.md` and `.env.example` now describe Forest. Old translated README and documentation-site setup entry points direct readers here rather than repeating obsolete installer/deployment instructions. Cloudflare material is historical gateway documentation, not a Forest hosting recommendation. Detailed operational contracts remain in [`deploy/`](../deploy/README.md); dated reports retain their original evidence scope.

Product naming changed in the documentation. The `9r` executable, Cargo library/package, some unit paths and release filenames remain compatible. This is not a binary/package/repository rename or a claim that an old upstream installer publishes the reviewed Forest build.

## Windows setup compared with the requested workflow

| Desired outcome | Current implemented path | Remaining limit |
| --- | --- | --- |
| Forest worker installed and enrolled | Verified `setup-worker.ps1` or independently trusted local binary/init | Setup requires preinstalled verifiers and its native GPU preflight |
| Automatic background startup/restart | Same-account Windows startup task and recovery launcher | Registration does not start it; account-policy/logged-out reboot needs target-host verification |
| llama-server installed | Operator provisions a pinned full compatible distribution; worker supervises it | No complete automatic runtime/DLL installer |
| ComfyUI/Python/PyTorch installed | Operator prepares the strict compatible runtime tree, pins and workflow | No bundle normalization, pip/dependency installer or custom-node support |
| Both engines have no open frontend | Native supervisors invoke API services on loopback and launch no browser | Native mode keeps one selected runtime/model, not two always-on engine services |
| Models on a chosen nondefault drive | Choose worker root before enrollment; use approved storage aliases for libraries | Native inference still uses `<root>/models`; aliases do not remap native engine paths |
| Models appear in engine catalog | Explicit GGUF load, exact ComfyUI search paths/workflow, or owner-managed endpoint catalog | No generic automatic import/conversion for arbitrary frameworks |
| One Windows command installs the entire stack | Not present in this revision | Requires a separately designed/versioned installer and actual Windows/GPU acceptance |

If two permanent engine services are required, configure reviewed external supervisors and integrate supported APIs, or extend the native supervisor deliberately. Documentation cannot turn the existing one-runtime model into two independent always-on services.

## Verification performed for this documentation change

Documentation verification checks relative file/heading links, fenced JSON parsing, examples against CLI/config/API source, environment-template formatting, and whitespace/diff hygiene. It does not run the documented installation commands against the user's machines. No Azure provisioning, existing master/worker restart, live model download, paid provider generation, Telegram send, or runtime installation is part of this documentation task.

Rust/UI source, worker scripts, service units, credentials, databases and production settings are unchanged. A documentation-only review does not justify a new application test-count or performance claim. Existing test reports describe only their named revision/environment. [Development](development.md) explains how to run new isolated software checks.

## Dated acceptance and current gaps

The [December 8 stored-model acceptance](../deploy/stored-models-acceptance-2026-12-08.md) records real seed download, direct private HTTPS copy, repeat provider download, file hashes/lengths, and local/PostgreSQL receipts. It covers two temporary Windows Server 2025 VMs on one private Azure subnet, running as SYSTEM. It does not establish a second physical drive, Wi-Fi peer traffic, a cross-site VPN, standard-user task policy, or native inference. The later [December 8 human UX acceptance](../deploy/human-ux-acceptance-2026-12-08.md) confirms deletion of the temporary group after its original TTL. Its workers appeared offline with last-reported telemetry.

The source includes Telegram's 13-command private-chat menu, four-record pagination, refresh/back navigation, exact confirmations, cancellation, and deployment receipts. The later human UX acceptance records actual browser navigation and live Bot API readback of all 13 private-chat commands, a matching webhook, and zero pending updates. Human Telegram button presses, perceived latency, delivery, cancellation, and accepted-operation tracking still require a real human conversation. Older fixture/browser reports remain scoped to their recorded environment.

LAN peer inventory comes from authenticated registration and verified location receipts at the master. Copies require explicit source and destination selection with direct supported private routing. UDP/mDNS discovery, automatic peer choice, cross-site hole punching, a WAN relay, a separate LAN bandwidth throttle, and silent provider fallback are not implemented. The [model guide](models.md#sync-verified-files-over-lan) lists current address, timeout, concurrency, and VPN constraints.

## Target-machine acceptance still required

Use a deliberate acceptance window on the actual worker account/hardware and retain real receipts:

1. Verified worker bootstrap and task launch, then a logged-out/sign-in-screen reboot.
2. DPAPI credential load, private ACL/reparse handling and whole-tree cleanup after a controlled crash.
3. Master outage/reconnect, session fencing, stale lease recovery and no duplicate command side effects.
4. Complete approved llama.cpp/ComfyUI bundle, native GPU offload/warmup and one real request per enabled workload.
5. Chosen-drive download with verified hashes and durable local/PostgreSQL path receipt, then direct peer sync to a second worker.
6. Canary binary update, replacement registration, runtime recheck and tested rollback/recovery.
7. Public HTTPS/production database verification, private object upload/delivery and actual Telegram receipt/authorization.

CPU/API-only machines can verify storage, commands, endpoint routing, transport and many recovery behaviors. They cannot prove the native GPU-only execution contract. Physical throughput, hardware sizing and provider-specific all-modality support require measurements on the intended combinations.

This documentation review is authorized for integration with the reviewed source. Integration and publication are controlled separately by the repository owner/controller. Documentation changes do not deploy software or extend the dated acceptance evidence.
