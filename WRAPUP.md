# Forest wrap-up

## Works

The current Forest source changes are recorded as accepted at the source and build level. The locked PostgreSQL-backed Rust suite completed with 699 passed, 0 failed, and 0 ignored. The Windows GNU target check passed, and the release binary was built successfully at `rust/app/target/x86_64-pc-windows-gnu/release/9r.exe` (33,638,400 bytes; SHA-256 `3e358e80329ca0563441aa7967297207e35e66f6053b0e59a0209e4f11de5cfb`). Formatting and `git diff --check` passed.

The final approved trial used resource group `forest-win-20261206-201718`, two Windows Server 2025 CPU-only VMs, and a five-hour TTL (18,000 seconds). Both workers bootstrapped and initialized, and the trial database recorded two workers, four sessions, zero jobs, zero video jobs, zero deployments, and zero operation events. No video generation request was made.

The exact acceptance report is [deploy/final-acceptance-status-2026-12-07.md](deploy/final-acceptance-status-2026-12-07.md). The redacted trial receipt is retained under `/home/ghostrider/.local/state/forest-windows-acceptance/20261206-201718/`.

## Run command

```sh
TEST_DATABASE_URL=postgresql://.../postgres?sslmode=disable cargo test --locked --manifest-path rust/app/Cargo.toml
```

The host memory gate may queue Cargo; that is expected. Use bare `cargo`, keep commands sequential, and do not bypass the gate.

## Cut or held back

No new feature was added during wrap-up. No new Azure resource group was created. The expired trial was not replayed. Video generation was not called. The existing unrelated staged and unstaged worktree changes were left untouched.

## Known problems and open gates

- The approved trial expired before a confirmed live `UPDATE_AGENT` replacement, reconnect, and durable `OP_RESULT` were observed. The signed source flow, handoff logic, failure receipt, and local journal tests are covered in source and test evidence, but the Windows replacement itself still needs a live run.
- The trial VMs were CPU-only Windows Server instances. RTX/CUDA offload rejection, GGUF throughput, real llama-server inference, ComfyUI execution, and GPU OOM/disk-full behavior remain unverified.
- Logged-out `ONSTART` Task Scheduler boot, DPAPI behavior in that state, sustained cancellation, interrupted media upload, RBAC/MFA/quotas, Telegram, and production media retention remain acceptance work.
- CGNAT was not exercised. The design uses worker-initiated outbound WSS over TCP 443; production validation still needs the real master hostname, certificate chain, proxy upgrade, and reconnect test.

## Cleanup

Azure reported the trial resource group absent (`az group exists` returned `false`). The five-hour deletion unit completed successfully with exit status 0. The trial master, release server, tunnels, and disposable PostgreSQL fixture were stopped; the recorded ports have no listeners.

## Time

Wrap-up completed within the requested window. No further cloud action is authorized by this wrap-up.
