# Forest cluster acceptance

This report records local software acceptance only. It does not establish production readiness. Forest remains a single Rust `9r` control plane with an embedded Next.js dashboard and PostgreSQL authority; the tested sockets, storage, runtime and database are loopback fixtures. No real provider, Telegram message, cloud, fleet, service installation, reboot, external network or physical GPU was used.

The per-command logs, screenshots and scratch native-smoke harness referenced below live in the ignored `.superpowers/sdd/FOREST_IMPLEMENTATION_PLAN/` review workspace. That workspace is temporary and will be removed after final independent review; the acceptance decisions, exact commands, counts, limits and durable commit are recorded here. Replay the committed browser check with `scripts/verify-cluster-browser.mjs`, exact embedded byte inventory with `scripts/verify-embedded-ui.mjs`, and launcher lifecycle checks with `node --test tests/native-launcher.test.mjs`; use the native CLI entry points and deployment docs for a fresh manual native readiness run. The one-shot `task-8c-native-smoke.mjs` harness itself is scratch evidence, not a committed replay tool.

## Final-source commands and results

All Cargo calls were bare, sequential, `--locked`, with no host-gate override, forced jobs, `RUSTFLAGS`, target cleanup or queued-build restart. PostgreSQL integration tests used only `postgres://forest@127.0.0.1:55439/postgres?sslmode=disable` as the disposable `TEST_DATABASE_URL`.

```sh
TEST_DATABASE_URL='postgres://forest@127.0.0.1:55439/postgres?sslmode=disable' cargo test --locked --manifest-path rust/app/Cargo.toml
```

Exit 0; current default-parallel final-source suite: 577 passed, 0 failed, 0 ignored. Target totals: library 483, dashboard 4, foundations 12, gateway 15, lifecycle 6, lifecycle transport 2, master 6, scheduler 8, security 14, worker 22, PostgreSQL live 4, rate limit 1, binary/doctests 0. The exact detailed output is retained in `task-9d-full-default.log` in the implementation evidence workspace; no warning/error lines occurred.

```sh
/tmp/forest-audit-tools/bin/cargo-audit audit --file rust/app/Cargo.lock --db /tmp/forest-rustsec-advisory-db --json
```

Exit 0; 335 lock dependencies, 1,617 advisories, database commit `7720381ba9643c278c87f0a39c94c5e129d1522d` (updated 2026-12-05T00:15:37+01:00), lock SHA256 `d9e845da352c4f441484a81d11c0758b5992d6704d3dd2a4da4f8bb7eb711a91`, zero vulnerabilities and zero ignored advisories. The scan reports informational RUSTSEC-2026-0543: chrono 0.4.45 is unmaintained, with no patched range. It remains explicit maintenance debt pending a separately scoped migration. Raw JSON and stderr are retained in `task-9d-dependency-audit.json` and `.stderr.log` in the implementation evidence workspace. The scanner itself is installed at `/tmp/forest-audit-tools/bin/cargo-audit` (0.23.0).

```sh
cargo build --locked --release --manifest-path rust/app/Cargo.toml --bin 9r
```

Exit 0; final committed Rust source and lock linked in 3m27s. Release binary SHA256: `2f5b8a4676fd3f91c8668e7bb01429d07a52dd899b08b1a16c80b4f33009fae5`. The literal log is retained as `task-9d-release-build.log` in the implementation evidence workspace.

```sh
node .superpowers/sdd/FOREST_IMPLEMENTATION_PLAN/task-8c-native-smoke.mjs
```

Exit 0 against that newly built release binary. Four PASS checks: `npm start` launches native `9r` and completes local PostgreSQL migration/recovery; 22 HTML/RSC route pairs and 26 script/style responses match embedded bytes exactly; overlapping master remains unready (503) without replacing current ownership; stop-old/start-new replacement is ready (200) with exactly one new owner. Result log: `task-9d-native-smoke.log` in the implementation evidence workspace.

```sh
BROWSER_RUST_BINARY=/devspace/Projects/Forest/rust/app/target/release/9r BROWSER_EVIDENCE_DIR=/devspace/Projects/Forest/.superpowers/sdd/FOREST_IMPLEMENTATION_PLAN/task-9d-browser node scripts/verify-cluster-browser.mjs
```

Final output: 24 browser PASS checkpoints, `result.json.status=passed`, `unexpectedFailures=[]`, covering roles, quotas, signed models, worker WS, fleet, jobs/SSE reset, media, MFA, deployment pause/resume/cancel, legacy and revoked-session flows. The exact log and machine result are retained in `task-9d-browser.log` and `task-9d-browser/result.json` in the implementation evidence workspace. The unchanged UI artifact inventory (`rust/app/ui/embedded-assets.json` SHA256 `8d63f428b09249016f6d51d7c0aa1c4dd3341e144603becf42fc77a557bdbe23`) and UI/build/browser verifier sources have no drift from reviewed 8C; consequently no redundant `./build.sh --rebuild-ui` was run. Reuse the reviewed 8C UI result: build exit 0, 3,972 source-to-embedded SHA256 mappings, 22 HTML/RSC route pairs and 26 script/style references; independent byte/inventory/ref verification exit 0; browser 24 PASS with `unexpectedFailures=[]`. 9D's fresh native/browser smoke re-verifies current final-source HTTP bytes and the dashboard workflows.

Focused additions were run individually after their final edits:

```sh
TEST_DATABASE_URL='postgres://forest@127.0.0.1:55439/postgres?sslmode=disable' cargo test --locked --manifest-path rust/app/Cargo.toml --lib native_wss_ -- --nocapture
TEST_DATABASE_URL='postgres://forest@127.0.0.1:55439/postgres?sslmode=disable' cargo test --locked --manifest-path rust/app/Cargo.toml --lib master_restart_fences_interrupted_media_receipt_and_retains_lease_until_expiry -- --nocapture
TEST_DATABASE_URL='postgres://forest@127.0.0.1:55439/postgres?sslmode=disable' cargo test --locked --manifest-path rust/app/Cargo.toml --test forest_dashboard real_attempt_events_measure_boundaries_and_keep_retry_and_missing_metrics_separate -- --nocapture
TEST_DATABASE_URL='postgres://forest@127.0.0.1:55439/postgres?sslmode=disable' cargo test --locked --manifest-path rust/app/Cargo.toml --test forest_worker live_worker_reports_monotonic_timing_separately_from_completion_result -- --nocapture
cargo test --locked --manifest-path rust/app/Cargo.toml --lib actual_loopback_comfy_http_ws_image_and_video_flow_matches_prompt_and_magic -- --nocapture
```

Final results: TLS 4/4; PostgreSQL media/master recovery 1/1; router timing 1/1; native worker timing 1/1; media fixture 1/1. The recovery fixture proves an upload's stale receipt cannot be fetched or settled after master replacement, the lease remains until expiry, and retry creates a fresh attempt. Its discarded first run passed all assertions but hit a test-only missing-directory cleanup panic; cleanup was corrected and final run is green. TLS's first run also passed actual handshake rejection but two over-specific rustls error-name assertions failed; message-based certificate hostname/expiry assertions now pass. These were fixture assertion/cleanup defects, not production TLS bypass or disclosure. All unique failed and final logs are retained in the ignored task evidence.

## Security, resilience and measurements

The native connection path uses `tokio-tungstenite` WSS with its normal WebPKI roots. A `cfg(test)`-only connector is not configurable from CLI or production runtime. Four real local TLS/WSS listener cases prove: self-signed/untrusted CA rejected; trusted CA with wrong hostname rejected; trusted CA with expired leaf rejected; and a separately injected test root permits a valid chain. In each negative, TLS failed before WebSocket upgrade and the server decrypted zero application bytes, so enrollment/reconnect AUTH credential was not disclosed. The positive listener receives AUTH. This is local certificate validation evidence, not verification of Render/office DNS, proxy egress or public service certificate operation.

The unchanged reviewed drills plus the added recovery fixture cover invalid worker enrollment/replay, current-session/attempt/lease fencing, forged canonical signatures and durable nonce replay, path traversal/collision/symlink/reparse and corrupted/truncated/range-resumed downloads, storage failure, runtime/GPU-offload fail-closed and crash/OOM/disk/offline handling, live cancellation/deadline/lease cleanup, sender-side queued token/completion cancellation/expiry fencing and contiguous post-cleanup acknowledgement, master ownership/restart/interrupted-token reset, media receipt/hash/owner authorization and no-stale-upload recovery, owner/RBAC/quota/MFA/CSRF and Telegram identity/nonce/dedup/outbox denial/retry behavior. Named drill source locations are navigable from `task-9-existing-drill-navigation.md`; that file is navigation, not evidence. Exact Task9B/9C implementation reports and focused integration logs retain details for their reviewed slices.

Measured observations from executable fixtures are boundary-specific: real PostgreSQL/router retry queue 30ms and master-observed TTFT 17ms; explicitly supplied worker timings are load 4ms, inference 200ms, first output 50ms, generation 140ms, 10 completion tokens; native worker plus local runtime observed load 0ms, inference 2ms, first output 2ms; Comfy loopback execute-to-artifact 25ms PNG, 25ms MP4, 24ms WebM; master/media restart-and-expiry fixture 50ms. The worker fault-and-cleanup loop observed pause-stream 1,006ms, OOM 4ms, disk error 15ms, runtime crash 14ms and cancellation under output backpressure 163ms, including fixture process cleanup; these include fixture synchronization, not comparable device benchmarks. The literal logs for router, worker, media, resilience and recovery measurements are under the temporary evidence path stated above. These are single local fixture observations with mixed clock/fixture costs, not benchmarks, service SLOs, model throughput estimates or GPU results. Existing scheduler policy consumes only bounded exact-model durable completion timings, reports missing data honestly and uses conservative fallback; no hardware rate is fabricated.

## Explicitly unverified gates

- Physical PC01–PC14 enrollment, connectivity, rollout, cancellation and capacity behavior.
- Windows binary execution/linking and actual DPAPI CurrentUser protection, DACLs, standard-account/password-backed ONSTART behavior, pre-login recovery, service/process-tree cleanup, reboot/resume.
- Real supported GPU/CUDA driver matrix, layer offload/VRAM proof, thermal behavior, actual llama.cpp model outputs and image/video model behavior, disk-full under physical storage load.
- External PostgreSQL TLS, public native WSS/DNS/proxy/firewall/office egress, Render/VPS/provider/cloud/storage setup, production backup and restore, hosted CI/release signatures and artifact publication.
- Actual Telegram delivery is intentionally untested; software denial, authorization, nonce replay/dedup and local outbox retry/failure handling are fixture-tested.

These limits preclude a production-ready claim. The local release and loopback acceptance do not waive change-control, deployment runbook or hardware qualification.
