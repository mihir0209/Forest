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

Initialization, append, rotation, and flush now share an in-process lease for each
runtime log path. The lease lives with the blocking writer state, and each pending
blocking operation retains that state. Aborting or dropping a capture therefore
cannot release the path while its filesystem mutation is still running. A
replacement capture waits asynchronously for the previous state to finish;
rotation keeps the existing lease. The registry stores weak references and prunes
expired entries. Filesystem initialization, permission checks, compaction,
rotation, writes, and explicit flushes execute on blocking workers. The original
append-mode handle alone did not prevent canceled recovery from corrupting a
replacement capture; this lease corrects that earlier lifetime gap.

Both paths reject symlinks/reparse points and non-regular targets before recovery;
opened-handle metadata is checked again. Unix also rejects hard links. Existing
private Unix permissions and the Windows account-only ACL routine apply to both
files. No malicious same-account path-race or general concurrent-writer guarantee
is added. The generated startup wrapper and its separate 16-MiB policy are
unchanged; the [Windows README](windows/README.md) now describes its continuous
per-line rotation accurately.

Frozen `rust/app/src/worker/runtime_logs.rs` SHA-256:

```text
9c1cbacef453a2546a52aa946b63bd4aae63c75c79bfa504a79ec35300c16ac5
```

## Exact local gates for the final ownership fix

The controller ran these commands sequentially from the repository root.
The focused command was first run with tests only
(RED), then with the repair (GREEN). Four synchronized cancellation regressions
supplement the original thirteen retention/security/capture tests. Recovery
pauses after its first actual copy chunk; append and rotation pause inside their
owning blocking mutation closures. Abort/await and immediate capture reuse must
leave replacement mutation waiting until release, then preserve exact bytes and
subsequent append/rotation bounds. Signals establish ordering; timeouts only
bound failures. The RED version used test-only blocking checkpoints before the
legacy Tokio append/rotation operations.

```sh
cargo test --locked --manifest-path rust/app/Cargo.toml worker::runtime::logs::tests --lib
cargo test --locked --manifest-path rust/app/Cargo.toml
cargo check --locked --manifest-path rust/app/Cargo.toml --target x86_64-pc-windows-gnu --tests
```

| Gate | Result |
| --- | --- |
| Focused RED | Exit 101; 13 passed, 4 failed, 0 ignored, 538 filtered out. All four new cancellation tests observe replacement `OpenMutation` instead of `WaitingForOwner`. No compiler warnings. |
| Focused GREEN | Exit 0; all 17 passed, 0 failed, 0 ignored, 538 filtered out. Tests inspect actual filesystem/capture behavior at the 1,048,576-byte production boundary. No compiler warnings. Completed `2026-12-06T11:27:57.574382+00:00`. |
| Complete locked Rust suite | Exit 0; 667 passed, 0 failed, 0 ignored across 17 harnesses. No compiler warnings. Completed `2026-12-06T11:34:27.972701+00:00`. |
| Windows GNU test compile check | Exit 0; completed `2026-12-06T11:35:29.058284+00:00`. The library emits 6 existing warnings; library tests emit 9 total, including those 6 duplicates and 3 test-only warnings. No diagnostics identify `runtime_logs.rs`. Compile check only; no Windows tests or binary were executed. |

GREEN, the full suite, and the Windows check all identify the frozen source hash
above. RED used tests-only source SHA-256
`13e5238dcb84ce7fe39e5222a49b25d092496c959d766882a16a54fbeec46319`.
The controller's task receipts are `final-red-receipt.json`,
`final-green-receipt.json`, `final-suite-receipt.json`, and
`final-windows-receipt.json`. Their corresponding log SHA-256 values are:

| Gate log | SHA-256 |
| --- | --- |
| Final RED | `87cb54b86bb3c1c8496f16a35e0ce0d05e2eeeee87ccca826fc50884e81cec0c` |
| Final GREEN | `32f4715dd81e12560831f15800b3eebd663fa26d43cdf6f76b9dea08f7276a7b` |
| Final complete suite | `e53231ff09eeb08e3a4828963305a0ee38c8baf5c05704edda0001fcfd146ec2` |
| Final Windows check | `8021ac0bcae5afadc04d993dc1a7f321bd9d1260ec4386d2d42271230617be34` |

The complete suite used `RUST_TEST_THREADS=2` and `TEST_DATABASE_URL` pointed at
a newly initialized, loopback-only PostgreSQL 18 fixture on port 33169 with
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
Internal capture serialization does not establish crash/power-loss atomicity or
coordination with arbitrary external writers.
