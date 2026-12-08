# Forest operational corrections

Spec: `/devspace/Projects/Forest/FOREST_CLUSTER_SPEC.md`.

## Global Constraints

- Work in `/devspace/Projects/Forest` and preserve all pre-existing edits and staged deletions. No staging, commits, pushes, or additional worktrees.
- Keep the single Rust `9r` master/worker architecture and embedded Next.js dashboard. Preserve working legacy provider routing.
- Runtime inventories and results must be real. No synthetic workers/models, silent model substitution, or paid video calls.
- No new Azure trial, resource group, VM, or TTL extension. Existing trial `forest-win-20261207-172420` expires December 8 at 03:54:20 IST.
- Keep signing keys/secrets server-side, retain worker-local command approval, session fencing, replay protection, RBAC and fresh MFA for privileged mutation.
- Bare sequential Cargo with `--locked`; no RUSTFLAGS environment or host-gate bypass. Controller alone runs builds. Serialize Next and Rust builds.
- Read relevant installed Next.js documentation before frontend edits. Do not author mobile tests.

## Task 1: Correct backend contracts and security diagnostics

Remove invented fallback model listing when no provider is configured; keep configured legacy providers. Investigate failed cluster jobs and expose accurate model provenance and availability without silent substitution. Add a guided model registration API using the existing server-side signing service: validate admin and fresh persisted-session MFA, build canonical manifests from actual advertised endpoint profiles or validated artifact fields, sign on the master and reuse existing manifest verification/persistence. Keep the original signed-manifest import API for advanced use. Return safe actionable MFA enrollment/rotation/verification errors and current enrollment state without leaking secrets. Diagnose the actual Telegram webhook denial, env versus dashboard binding behavior, and correct any application fault. Add focused Rust/security regression coverage. Do not mutate live credentials or bypass existing MFA to make a test pass. Produce API contract for Task 2. Do not build; controller handles serial validation.

## Task 2: Make operational dashboard flows usable

Consume Task 1's contracts. Show Cluster as an internal provider in the normal Providers page with real fleet/catalogue state. Show exact underlying runtime/model and availability reasons, disable admission of unavailable profiles in chat, and display real job failures clearly. Replace mandatory raw JSON model registration with a guided form that signs on the master; retain advanced signed import. Add EXECUTE_COMMAND deployment flow selecting real shared worker-approved command profiles, respecting fixed/remote_args/shell_command modes and exact confirmation binding; display per-worker bounded stdout/stderr, exit code and timing. Improve MFA enrollment/rotation UX with explicit state, actionable errors, purpose and current-code instructions. Ensure Telegram setup clearly exposes allowlisted IDs and binding state. Do not put signing keys in browser or imply arbitrary commands are approved when no worker profile permits them. Read installed Next docs. Do not build; controller handles serial validation.

## Task 3: Real acceptance, deployment and report

Run meaningful Rust tests and the embedded UI production build sequentially. Restart the current master preserving master.env and data. Verify actual webhook registration and binding, no fabricated /v1/models entries, readable failures and guided flows through the actual browser. Use only the existing two Windows workers for an approved real command fan-out if time before their fixed expiry permits. Keep raw credentials private. Leave frontend open for user testing; report proven results, exact limitations and next actions. Independent task and final reviews use scoped diffs; record capacity failures honestly. Update WRAPUP and correction ledger.
