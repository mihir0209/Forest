# Acceptance receipt integrity validation, December 6, 2026

**Local reporting checks pass. Forest remains partially accepted and is not
production accepted.** This repair changes receipt validation and reporting;
it does not change the results of the [closed Windows trial](windows-trial-2026-12-06-final.md).

Implementation commit: `7b8d1848a3c6723a7adab4d1ed7e2801aea21266`.
The four changed files are the existing Python acceptance tool and unittest
module, its JSON schema, and the [acceptance procedure](windows-trial-acceptance.md).
No Rust, UI, dependency, historical trial receipt, or deployed binary changed.

## Corrected behavior

The overall result now includes every retained status from `checks`,
`source_builds.gates`, `probe_runs.endpoints`, and `probe_runs.recovery`.
Any FAIL produces FAIL, including alongside a successful retry. Otherwise,
UNSUPPORTED, UNVERIFIED, or missing mandatory evidence produces INCOMPLETE.
Endpoint and recovery records and optional generation results are validated
with fixed rejection codes that do not echo rejected values.

The only optional exclusion is
`{"scope":{"video_generation":"excluded_by_user"}}`. It removes only video
endpoint-presence requirements in both fixture and external-API layers. All
other modality, activation, binary-identity, build, recovery, mandatory-check,
TTL, cleanup, and timestamp requirements remain. Absent scope preserves the
legacy five-modality requirement. Scoped video PASS, FAIL, or UNSUPPORTED
evidence creates a conflict and cannot yield an overall PASS. UNVERIFIED
video evidence remains visible and keeps the result INCOMPLETE.

Scope does not prove authorization, measured zero requests, video support, or
production acceptance. These rules cannot turn the historical failed trial
into a successful one. The exclusive JSON/Markdown report writer remains
covered by tests.

## Local verification

The implementer ran the full existing module before the production change
(RED) and after it (GREEN):

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover -s deploy -p 'test_real_machine_acceptance.py' -v
```

| Gate | Result |
| --- | --- |
| RED | Exit 1; 53 tests, 110 failing regression subcases, no errors. |
| First implementation run | Exit 1; two dictionary-validation test expectations were wrong. The expected fixed codes were corrected without changing production behavior. |
| Final GREEN | Exit 0; 53 tests passed in 0.940 seconds; no failures, errors, skips, or warnings. |
| Controller schema check | Draft 2020-12 schema itself validates. All 12 independent schema/semantic cases pass on the committed source. |
| Diff check | `git diff --check` passes. |

The independent cases cover legacy success, explicit video-excluded success,
retained failure in each of the four evidence groups, arbitrary/null scope,
malformed endpoint status/type, malformed recovery check, and a PASS that
contradicts `real_generation: FAIL`. This check used the existing complete
receipt fixture and installed `jsonschema`; no dependency was added to the
stdlib-only unittest module. Structural validity remains distinct from the
Python aggregate acceptance result.

The full module uses synthetic receipts, mocks, and existing local fixtures;
it makes no provider generation request. No Cargo run was needed for these
Python/schema/documentation changes. The unchanged Rust source retains its
separate [667-test verification and Windows compile check](runtime-log-validation-2026-12-06.md).

Source hashes for the implementation:

| File under `deploy/` | SHA-256 |
| --- | --- |
| `real_machine_acceptance.py` | `ae24129f4228c3fbaeb14c4466c85acf1020dea05b1817082c11c07dcd6a77c8` |
| `test_real_machine_acceptance.py` | `0841c6125c77a69d6487f627d25b16f7ad5504510a07f0a9a4047ff30ced43b3` |
| `windows-trial-receipt.schema.json` | `b6ab1a1c29140252837e2357b5cf3a946d4749c5f3631beb88b5e4e7e563325b` |
| `windows-trial-acceptance.md` | `56ae8c1a44debf93f12ce8e8d24061f21aaa5898c10d68eed2f9c44832c7961f` |

The temporary RED and GREEN logs were reviewed; their SHA-256 values are
`37352a768fb376fdda2f7930c976f4523f2238bc1627192529c60801d66e5d66`
and `a8ebcce1f6bc0a4c7bf782eace3974f8bb7b1ffa4b26ea4156b0bcde6fab98ab`.
Those hashes identify the supplied logs; they do not preserve their contents.

## Acceptance boundary

The historical live trial remains 78 cumulative check records: 67 PASS and
11 FAIL, with zero video jobs recorded. Its resource-group deletion was
confirmed on December 6, 2026 at 09:44:17 UTC. This follow-up performs no Azure
operation, deployment, service installation, credential inspection, paid API
request, or external video generation.

Logged-out boot and automatic endpoint-child restart still need successful
Windows runtime verification. The real PNG contract remains failed; local
strict rejection does not prove provider PNG output. GPU/CUDA/GGUF, real
ComfyUI, and the other production acceptance gates remain open as detailed
in the closed trial and [local repair report](local-acceptance-repairs-2026-12-06.md).
