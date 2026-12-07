# Forest wrap-up

Signed canary updates passed on both Windows workers. The approved five-hour Azure group `forest-win-20261207-084140` is deleted and the local trial services are stopped. The trial used CPU-only Windows Server 2025 and made no provider or video requests.

A local PostgreSQL-backed `9r serve` master received outbound WSS sessions from both workers. After fresh administrator MFA, `PC01` updated as canary, then `PC02` updated. Both recorded durable completion, matched the signed release hash, reconnected, and retained their scheduled tasks. The checksum-modified baseline establishes executable replacement mechanics. A version-to-version upgrade remains untested.

The current checkout passed 700 locked PostgreSQL-backed Rust tests, including the mixed-fleet update-target regression that excludes Linux and unknown-OS workers. The Windows GNU target check and Linux and Windows release builds also passed. The current Windows release is 33,639,424 bytes with SHA-256 `c90c276e79ac58fa07917560369adb874a6fb385b64e1103fbbdf0385967d14f`. It was rebuilt locally after the trial and has a different hash from the Azure-tested release.

```sh
TEST_DATABASE_URL='postgresql://.../postgres?sslmode=disable' cargo test --locked --manifest-path rust/app/Cargo.toml -- --test-threads=1
```

The current embedded dashboard passed local browser verification for release availability, administrator MFA, canary selection, and operator restrictions. The generated launcher parsed and seven PowerShell helper cases passed on Linux, including verified rollback and rejection of changed or linked files.

Production acceptance remains open. A scoped independent review found two handoff limits. An interruption before the launcher marker can require resubmission, and failed rollback can require local recovery before the worker can report its failure. The exact rebuilt artifact, live rollback, automatic custom endpoint recovery, logged-out standard-user startup, Windows 11 GPU inference, and office CGNAT still need Windows verification. The earlier Windows trial passed text, embeddings, image delivery, and speech. Its requested PNG came back as JPEG.

The live rollout receipts and deletion request were recorded by the cutoff. The rebuild, final sequential suite, and evidence reconciliation finished afterward; the disposable PostgreSQL fixture is stopped. The wrap-up preserves unrelated staged changes. The source has local builds and test receipts from the working tree, and the existing wrap-up tag points to the earlier commit. See the [full acceptance report](deploy/final-acceptance-status-2026-12-07.md).
