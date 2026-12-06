# Local acceptance repairs, December 6, 2026

**Local source gates pass. Windows acceptance remains incomplete. Forest is not production accepted, and the overall acceptance goal remains active.** This follow-up records controller-owned local verification of source commit `63ff5ef598fc497df9deb7d784bd45dc42a7b842`. It does not change the closed [Windows trial report](windows-trial-2026-12-06-final.md) or its [JSON companion](windows-trial-2026-12-06-final.json).

## Repairs and source provenance

- `ace30fb589f32d46258cb5422f983aa6a26a49a8` enforces explicit image `output_format` values `png`, `jpeg`, and `webp` across binary, inline base64, and approved-URL responses. Mismatches fail rather than relabel, transcode, or resubmit generation. Omitted or null format retains detected-format behavior. Existing MIME/magic, size, identity, and URL protections remain. See [the endpoint contract](worker-openai-compatible.md).
- `63ff5ef598fc497df9deb7d784bd45dc42a7b842` makes Windows task registration success explicitly registration-only. Numeric registration exceptions remain distinct from Task Scheduler `LastTaskResult`. The installer preserves the credential-backed same-account task and adds no automatic launch or S4U fallback. The [Windows procedure](windows/README.md) separates deliberate launch observation, master readiness, and logged-out reboot acceptance.
- Independent Task 1 and Task 2 reviews approved specification compliance and code quality with no actionable findings. Their evidence is source-level. Task 1's six focused tests passed after three expected mismatch failures. Task 2's five focused tests passed after three expected message-contract failures and two preservation passes.

Image regressions use local synthetic format headers. They verify encoded-format handling and byte preservation, not complete image decoding. Generated-script tests inspect the Windows registration contract, not PowerShell or Task Scheduler execution. No source changed during the final gates.

## Final local gates

The controller ran these exact Cargo commands from the repository root against the frozen source:

```sh
cargo test --locked --manifest-path rust/app/Cargo.toml
cargo build --locked --manifest-path rust/app/Cargo.toml --bin 9r
cargo build --locked --manifest-path rust/app/Cargo.toml --target x86_64-pc-windows-gnu --bin 9r
```

| Gate | Recorded result |
| --- | --- |
| Complete locked Rust suite | Exit 0. 650 passed, 0 failed, 0 ignored: 538 library tests and 112 integration tests. Binary and documentation test targets each contained 0 tests. No compiler warnings. |
| Actual database activation | `TEST_DATABASE_URL=postgresql://forest_test@127.0.0.1:44103/postgres?sslmode=disable` was supplied to the suite. Database-backed bodies ran against isolated PostgreSQL 18, including schema, leases, media, security, and live PostgreSQL integration coverage. |
| Linux binary build | Exit 0. No compiler warnings. |
| Windows GNU binary cross-build | Exit 0. Target `x86_64-pc-windows-gnu`; output identified as PE32+ x86-64. Six compiler warnings remain. This does not establish Windows execution. |
| Fixture cleanup | PostgreSQL stop exited 0; `postgres_stopped=true` and `temporary_database_removed=true`. The controller recorded cleanup at `2026-12-06T10:19:19.495609+00:00`. |

The fixture used a new temporary data directory and socket directory, trust authentication restricted to loopback, and port 44103. It reused no closed-trial storage or services. The controller owned initialization, startup, and teardown. The JSON companion preserves the exact fixture commands and cleanup receipt summary.

The first database-fixture run omitted explicit `sslmode=disable`. Twelve library tests failed at TLS negotiation before database assertions, with 526 passed and 0 ignored. The controller corrected only the fixture URL and reran successfully. The earlier Task 1 suite reported 646 passes without a database URL; environment-gated database bodies in that run did not establish PostgreSQL acceptance. The final 650-pass run supplies that missing local coverage.

The first Windows cross-build could not find `x86_64-w64-mingw32-dlltool`. The controller extracted distro GCC 13-posix and GNU Binutils 2.45.90.20260125 locally, then reran the same locked build with a process-local PATH override. No system installation or source repair was required. The successful build reports six existing unused-import or variable warnings: `std::fs`, `PathBuf`, and two `home` variables in `cli/service.rs`, `mut` in `cli/daemon.rs`, and `path` in `worker/lifecycle_fs.rs`.

Those compiler warnings differ from expected runtime WARN/ERROR diagnostics in negative tests, including closed/full queues, cancellation, timeouts, database loss, and recovery. The final test suite passed with those deliberate fault diagnostics. Existing tests also use local synthetic video protocol fixtures. This follow-up made zero external video generation requests, zero paid-provider requests, and zero Azure operations. It provisioned no cloud resources. Relevant Python acceptance files did not change, so this follow-up adds no Python rerun claim. The reporting agent ran no Cargo commands or new tests.

## Retained Windows failures and deployment limits

All historical live master and worker acceptance still belongs to `1a5b75916efac17fb4487574fa64d0363f88fb61`, abbreviated `1a5b7591`. Neither these repairs nor earlier locally gated corrections became accepted Windows runtime evidence. The closed trial's corrected upload timed out after 180 seconds before remote task stop or binary copy.

- Pre-login boot remains **FAIL/open**. Win32 error 1326, Task Scheduler value 2147943726, and zero native worker processes establish task-account logon rejection before native startup. The account/provisioning cause is unknown. The task was manually provisioned, so this does not establish that the generated installer failed or that DPAPI is defective. Registration-only diagnostics do not repair the account or prove logged-out startup.
- Automatic supervised endpoint-child replacement remains **FAIL/open**. The locally gated watchdog correction was not deployed. Manual task recovery and a later native-worker restart pass do not close the child-recovery failure.
- The historical requested PNG versus actual decoded 1024-by-1024 JPEG remains **FAIL**. Strict image-format rejection has not been tested against the real provider or Windows workers. Local rejection checks do not prove that the provider can produce a matching PNG.
- The closed trial is torn down. Cloud deletion was confirmed at `2026-12-06T09:44:17.784848+00:00`; all five trial-owned local units were inactive and trial PostgreSQL was stopped. No current worker availability is claimed.

The closed report retains the other failures and reruns, including initial actor-authentication failures, the unknown-model 4xx expectation that received 503, and the initial worker-kill and wrapper-test failures. Its 78 cumulative check records, 67 PASS and 11 FAIL, are not unique feature coverage. Those results are not replaced by local source tests.

Open acceptance still includes authorized Windows activation with per-component provenance; logged-out boot under the DPAPI identity; automatic child recovery; real-provider format behavior; and Windows 11 RTX 5090 GGUF/CUDA, GPU telemetry, CPU-fallback rejection, ComfyUI, and pre-login GPU readiness. Production log rotation, broader failure drills, signed model lifecycle/canary behavior, retention, and full RBAC/MFA/dashboard/Telegram acceptance remain open as detailed in the closed report. Video generation remains user-excluded. LAN distributed inference remains disabled and unverified.

## Architecture and GGUF clarification

Workers use a stable public master WSS URL ending in `/ws/v1/workers`. A stable DNS name lets reconnects follow a changed master IP, subject to working DNS, TLS, and reachability. `control_url` in `config/worker.json` and validated `FOREST_CONTROL_URL` override are startup configuration. Changing the URL requires a worker restart; an existing process does not hot-reload the environment.

Workers initiate outbound WSS over TLS, so the design requires no inbound PC ports and supports workers behind CGNAT. The CPU-only VM trial did not verify the office CGNAT path. Fleet size is configurable, not limited to fourteen machines. Two Windows workers were tested live; scale beyond two remains unbenchmarked, and the user excluded fourteen-worker acceptance.

Custom endpoints require locally approved profiles bound by digest and exact model identity to signed catalogue entries. Callers cannot choose arbitrary destinations or credentials. Endpoint readiness proves an API identity contract, not local model weights or GPU hardware. [Approved startup](../docs/worker-endpoint-startup.md) supervises a pinned executable with an exact model probe. [Signed commands](worker-commands.md) use target-bound approval, confirmation, fencing, and durable deduplication. Explicit remote execution grants the worker account's authority; it is not a sandbox or an exactly-once guarantee for external side effects.

Retain llama.cpp as Forest's default GGUF runtime. The controller's December 6 official-source research found GPU/CPU quantized inference plus OpenAI-compatible chat, Responses, embeddings, and speech for supported models in the [llama-server documentation](https://github.com/ggml-org/llama.cpp/blob/master/tools/server/README.md). The [vLLM GGUF documentation](https://docs.vllm.ai/en/latest/features/quantization/gguf/) describes GGUF support as experimental and under-optimized, with possible feature incompatibilities. This supports the default choice, not a comparative speed result. Engine performance depends on hardware, model, quantization, and context benchmarks. Other generation capabilities require an explicitly approved runtime or endpoint; GGUF or API compatibility does not imply every image or video endpoint is supported.

## Evidence retention

The [JSON companion](local-acceptance-repairs-2026-12-06.json) retains controller receipt summaries, command results, validated source hashes, and SHA-256 hashes of the supplied logs and reviews. Raw local working receipts were temporary and are not durable links or bundled artifacts. A hash identifies the supplied bytes; it does not preserve their contents. The closed trial reports remain the durable source for historical Windows results. This report records no new Windows run, provider request, cloud operation, or credential inspection.
