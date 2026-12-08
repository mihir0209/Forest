# Forest final acceptance status, December 6, 2026

**Status: partially accepted; production acceptance remains open.** This report consolidates the latest local source validation and the closed Windows trial. The trial's isolated Azure resource group was confirmed deleted. No video-generation request was made.

## Verified

- Current source HEAD is `1f5fe4df`. Its complete locked Rust suite passed with a fresh loopback PostgreSQL fixture: 572 library tests and 685 tests total, with no failures. The current source received a clean scoped review for the final image-format repair. A whole-branch review is pending.
- The Windows trial exercised two CPU-only Windows Server 2025 workers with a local Rust master and PostgreSQL. Text, embeddings, image delivery/decoding, and speech delivery with MP3 decoding passed at the scope recorded in the [trial report](windows-trial-2026-12-06-final.md). Six jobs distributed across both workers with durable replay. Sampled cancellation, network reconnect, master restart, and PostgreSQL outage/recovery checks passed.
- The trial also demonstrated worker-initiated WSS, so workers did not require inbound ports. Office CGNAT was not tested.
- The explicit image-format guard now checks returned image bytes and rejects an unverified or mismatched requested format instead of silently labelling it. Synthetic regressions cover PNG/JPEG/WebP and Cloudflare data-URL MIME. They do not establish real-provider PNG behavior.
- Existing evidence includes Windows GNU cross-builds and PostgreSQL-backed local Rust suites. These are compile/source checks, not Windows 11 runtime acceptance.

## Failed or unverified acceptance gates

- **Logged-out startup:** the closed VM reboot check failed before the native worker started. Task Scheduler reported Win32 error 1326 (2147943726); the cause in account provisioning or local policy is unknown. This does not establish a DPAPI failure.
- **Endpoint-child recovery:** automatic supervised endpoint-child replacement failed in the closed trial. A watchdog correction was gated locally but was not deployed to the trial workers; the source suite cannot close this live gate.
- **Image contract:** the trial's requested PNG decoded as JPEG at 1024×1024. The strict local fix prevents accepting that mismatch but no corrected real-provider result was recorded.
- **Current catalogue fit:** a later catalogue snapshot contained 3,819 records but no explicit modality fields. It listed the tested text family and an embedding model. The user-supplied Flux image ID and `google-tts/en` were absent from that snapshot; the exact Veo ID was also absent. Differently prefixed Veo entries appeared. Catalogue absence alone does not prove the corresponding generation endpoint fails. No video call was made.
- **Hardware and framework:** Windows 11 GPU/CUDA, GGUF inference, GPU telemetry and CPU-fallback rejection, real ComfyUI generation, and pre-login GPU readiness remain unverified. The trial machines were CPU-only Windows Server VMs.
- **Remaining system acceptance:** signed install/resume/hash/switch/rollback and canary lifecycle, disk-full/GPU-OOM behavior, broader stale-frame fencing and cancellation, interrupted uploads and retention, and complete RBAC/MFA/quotas/dashboard/Telegram/audit behavior remain open as detailed in the [trial report](windows-trial-2026-12-06-final.md).

The trial recorded 67 PASS and 11 FAIL check entries across 78 cumulative records. These are not unique feature coverage; failed results remain visible even where a later, narrower rerun passed. No claim is made that the current Windows workers are running: the trial services were stopped and the resource group no longer exists.

## Engine recommendation and test boundary

`llama.cpp` remains the recommended GGUF starting point based on its documented GPU/CPU inference and OpenAI-compatible chat, Responses, embeddings, and supported speech paths. This is a documentation-based recommendation, not a comparative benchmark; speed depends on model, quantization, context, and hardware. GGUF support in vLLM is documented as experimental and under-optimized. No real GGUF/CUDA benchmark was possible on the CPU-only trial VMs.

The user excluded video generation. The trial recorded zero video jobs; local synthetic protocol tests, if present in the Rust suite, do not count as provider video generation.

## Evidence references

- [Closed Windows trial report](windows-trial-2026-12-06-final.md) and [JSON evidence](windows-trial-2026-12-06-final.json)
- [Local acceptance repairs](local-acceptance-repairs-2026-12-06.md)
- [Worker recovery validation](recovery-lease-validation-2026-12-06.md)
- [Runtime log validation](runtime-log-validation-2026-12-06.md)
- [Receipt integrity validation](receipt-integrity-validation-2026-12-06.md)
