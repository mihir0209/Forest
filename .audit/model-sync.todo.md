# Forest overnight model sync

- [x] Read the Principles section of poteto-mode.
- [x] Phase A: Frame.
- [x] Phase B: Design the workflow.
- [x] Phase C: Run the loop.
- [x] Recover MFA locally and expose command composer.
- [x] Implement signed stored model recipes, safe paths and download receipts.
- [x] Implement authenticated HTTPS LAN export and sync.
- [x] Build guided dashboard controls and repeat download.
- [x] Run isolated negative tests and full Rust suite. 717 passed, zero failed or ignored.
- [x] Build embedded UI and native Linux/Windows binaries sequentially. Signed final Windows replacement verified on disk on both workers.
- [x] Provision the one newly authorized eight-hour Windows trial with deletion timer. Existing group expires December 8 at 13:50:19 IST.
- [x] Download actual Granite bundle on first worker through master. Eight files, 1,166,733,480 bytes.
- [x] Sync bytes over private LAN to second worker and inspect hash/path/DB/disk receipts. All 24 files across three copies matched, including repeat download.
- [x] Verify browser and leave it available for owner testing. Login page open; owner has no active or pending MFA enrollment.
- [x] Phase D: Keep the audit trail. deploy/stored-models-acceptance-2026-12-08.md.
- [x] Phase E: Verify and hand back. Operational checks and owner instructions are recorded in the acceptance report. The independent review gate remains separate and blocked.
- [ ] BLOCKED: independent review. Initial dispatches and the final read-only retry failed before execution with “Selected model is at capacity.” No independent verdict exists.

Throughput checkpoint. Reuse the current signed rollout transport, journal and safe filesystem code. Do not build a parallel control plane. First gate is a compilable signed package fetch with negative validation. Second is direct pinned HTTPS transfer. Third is live two-worker evidence.
