# Runtime log retention validation, December 6, 2026

**Local source gates pass. Windows runtime acceptance remains incomplete.**
This scoped repair follows the [local acceptance repairs](local-acceptance-repairs-2026-12-06.md)
and preserves the outcome of the [closed Windows trial](windows-trial-2026-12-06-final.md).
It does not reopen that trial or establish production acceptance.

## Repair and source

Native runtime initialization now bounds both the active `.log` and its single
`.log.1` archive to 1,048,576 bytes each, preserving the recent tail of oversized
files through a fixed 65,536-byte buffer. Bounded files keep all existing bytes.
Appends rotate before crossing the production limit; an individual record larger
than the limit is rejected before either file changes. Write handles retain
append mode, and completed capture flushes the final redacted write.

Both paths reject symlinks/reparse points and non-regular targets before recovery;
opened-handle metadata is checked again. Unix also rejects hard links. Existing
private Unix permissions and the Windows account-only ACL routine apply to both
files. No malicious same-account path-race or general concurrent-writer guarantee
is added. The generated startup wrapper and its separate 16-MiB policy are
unchanged; the [Windows README](windows/README.md) now describes its continuous
per-line rotation accurately.

Frozen `rust/app/src/worker/runtime_logs.rs` SHA-256:

```text
48cc9f17618c78058905ee3d5ab141cb55be9e7edc14a119b6f13e48b91b5931
```

## Exact local gates

The controller ran these commands sequentially from the repository root against
the frozen runtime source. The focused command was first run with tests only
(RED), then with the repair (GREEN):

```sh
cargo test --locked --manifest-path rust/app/Cargo.toml worker::runtime::logs::tests --lib
cargo test --locked --manifest-path rust/app/Cargo.toml
cargo check --locked --manifest-path rust/app/Cargo.toml --target x86_64-pc-windows-gnu --tests
```

| Gate | Result |
| --- | --- |
| Focused RED | Exit 101; 6 passed, 7 failed, 0 ignored, 538 filtered out. The seven failures expose oversized active/archive retention, oversized-record acceptance, non-regular archive acceptance, archive symlink acceptance, Unix hard-link acceptance, and archive permission recovery. No compiler warnings. |
| Focused GREEN | Exit 0; all 13 passed, 0 failed, 0 ignored, 538 filtered out. Tests inspect actual filesystem/capture behavior at the 1,048,576-byte production boundary. No compiler warnings. |
| Complete locked Rust suite | Exit 0; 663 passed, 0 failed, 0 ignored across 17 harnesses. No compiler warnings. Completed `2026-12-06T11:03:52.836126+00:00`. |
| Windows GNU test compile check | Exit 0; completed `2026-12-06T11:05:47.784218+00:00`. The library emits 6 existing warnings; library tests emit 9 total, including those 6 duplicates and 3 test-only warnings. No diagnostics identify `runtime_logs.rs`. Compile check only; no Windows tests or binary were executed. |

The complete suite used `RUST_TEST_THREADS=2` and `TEST_DATABASE_URL` pointed at
a newly initialized, loopback-only PostgreSQL 18 fixture on port 38953 with
explicit `sslmode=disable`. Database-backed test bodies ran. The controller
confirmed fixture shutdown and removal of its temporary directory afterward.
No closed-trial database or cloud resource was reused.

The Windows library warnings are unused `std::fs` and `PathBuf` imports in
`rust/app/src/cli/service.rs:1` and `:2`, unused `home` variables there at lines
128 and 239, unnecessary `mut` in `rust/app/src/cli/daemon.rs:217`, and unused
`path` in `rust/app/src/worker/lifecycle_fs.rs:23`. The additional test warnings
are unused `journal::OperationState` in
`rust/app/src/worker/connection_writer_tests.rs:4`, unused `EndpointProfile` in
`rust/app/src/worker/endpoint_startup.rs:173`, and dead-code `pinned` there at
line 176. These owners are outside this repair; no unrelated cleanup was made.

Targeted source/document checks also pass:

```sh
rustfmt --check --edition 2024 rust/app/src/worker/runtime_logs.rs
git diff --check -- rust/app/src/worker/runtime_logs.rs deploy/windows/README.md deploy/runtime-log-validation-2026-12-06.md
```

## Acceptance boundary

This is Linux filesystem/capture evidence plus Windows cross-compilation.
It does not demonstrate Windows reparse-point rejection, ACL application,
PowerShell execution, Task Scheduler launch, DPAPI decryption, CUDA readiness,
or sign-in-screen reboot recovery. Existing failed or incomplete Windows
acceptance remains open. This follow-up made zero cloud operations, zero paid
provider requests, and zero external video generation requests. Existing local
synthetic video fixtures ran only as part of the complete Rust suite. No
credentials, provider bodies, or large raw logs are retained in this note.
