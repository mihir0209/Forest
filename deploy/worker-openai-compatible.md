# Locally approved OpenAI-compatible endpoints

An optional `openai_compatible` array in `config/worker.json` connects a worker
to an existing API. Merge the field from
[the example](worker-openai-compatible.example.json) into the configuration
created by `9r worker init`. This resource class reports endpoint capacity;
it supplies no evidence of GPU hardware, physical model weights, or local
inference. The llama.cpp and ComfyUI GPU readiness requirements still apply.

Each profile binds an exact catalogue `model_id` and `version`, the requested
`upstream_model`, a finite list of accepted response model identities, API base
URL, protected credential path, capabilities, and concurrency. The runtime and
runtime version advertised to the master are `openai-compatible` and
`openai-compatible-v1`. The base URL is the API prefix, normally ending in
`/v1`: the worker appends `/models` and the fixed operation path documented below.

The base URL accepts literal loopback HTTP (also `localhost`) or remote HTTPS
with certificate and hostname verification. Userinfo, queries, fragments,
backslashes, control characters, and encoded path separators are rejected.
Redirects and environment HTTP proxies are disabled. Requests cannot provide
destinations, authorization, custom headers, or arbitrary additional options.
Only the local worker configuration selects the destination and credential.

For a text profile, `capabilities` contains `chat` and may also contain `chat-stream`.
`concurrency` must be exactly `1`; larger values are rejected because a worker
executes one fenced attempt at a time. Separate workers provide real fleet
parallelism. Profiles support nonstream JSON and SSE chat completions.
The existing `/v1/messages` and `/v1/responses` translators convert requests
and results through the same cluster job protocol. Gemini content generation
uses that same text path. Independently approved multimodal capabilities use
the fixed mappings below. A profile without `chat-stream` rejects streaming admission.

## Protect the credential under the worker account

Use the credential file path in the profile, relative to the worker root under
`config`. Store the key through the worker command while running as the actual
worker service account:

```sh
9r worker profile-secret --config /absolute/worker-root/config/worker.json --profile custom-text@v1
```

The command reads a masked terminal prompt. For private automation, add
`--token-stdin` and feed the value directly through a protected pipe; never put
the key in arguments or shell history. Existing credentials are not overwritten.
Windows uses DPAPI CurrentUser and a private account ACL. Unix uses an owned
private file with no group or other permission bits. Missing, symlinked,
improperly protected, invalid, or empty credentials fail before inventory is
advertised. DPAPI enrollment and runtime loading must use the same account and
logon context capable of decrypting its protected data.

## Bind the local profile to a signed catalogue entry

1. Configure the local profile, initially using 64 zeroes for `manifest_sha256`.
2. Run the exact digest command:

   ```sh
   9r worker profile-digest --config /absolute/worker-root/config/worker.json --profile custom-text@v1
   ```

   It prints one lowercase SHA-256 digest and needs no credential or network
   connection. It includes every semantic profile field with serde defaults
   applied, and excludes `manifest_sha256` to avoid a circular hash. Credential
   path components are serialized with `/` on every platform. The worker root,
   OS, control URL, and credential contents are outside the digest. Use the same
   base URL string, alias/capability order, and relative credential path across
   operating systems when sharing one catalogue entry. An omitted or empty
   response alias list means exactly the configured upstream model.
3. Insert that digest as `endpoint_profile.profile_sha256` in the manifest:

   ```json
   {
     "model_id": "custom-text",
     "version": "v1",
     "workload": "text",
     "runtime": "openai-compatible",
     "runtime_version": "openai-compatible-v1",
     "min_vram_mb": 0,
     "min_disk_bytes": 0,
     "files": [],
     "endpoint_profile": {
       "profile_sha256": "<digest printed by the worker CLI>",
       "upstream_model": "glm-family",
       "response_models": ["glm-family", "@cf/zai-org/glm-5.3"],
       "capabilities": ["chat", "chat-stream"],
       "concurrency": 1,
       "resource_class": "endpoint"
     }
   }
   ```

4. Sign the canonical manifest with the existing Ed25519 catalogue signer and
   register its `SignedManifest` envelope using `POST /v1/admin/models`.
5. Put the returned `manifest_sha256` into the local profile and start the worker.

The master rejects inventory whose digest, requested identity, accepted aliases,
capabilities, runtime or resource class differs from the signed catalogue.
Endpoint manifests contain no downloadable weight files and reserve zero VRAM.
GPU manifests require positive minimum VRAM. Inventory and administration APIs
expose only public catalogue metadata; they never expose the URL, credential
path, credential content, or caller headers. Endpoint leases explicitly carry
`resource_class:endpoint` separately from measured GPU telemetry.

The worker probes the exact requested model in a bounded `/models` list (up to
32,768 entries and 4 MiB), and periodically reprobes while ready. Response aliases
need not appear in that list. Every completion and identity-bearing SSE event
must match a locally approved response identity; the worker still sends exactly
`upstream_model` on every request. Accepted results are presented as
`cluster/<model_id>@<version>`. This is an API identity assertion, not a physical
weights assertion. Provider `model_not_found` errors fail the attempt without
substitution. Safe error codes are retained; provider bodies, keys and URLs are
excluded from errors.

The existing session fences, durable journal, deadline and lease cancellation,
bounded queues, SSE decoder and 30 ms/16-event batching apply. Completion JSON
is capped at 196,608 bytes, SSE at 2 MiB total with bounded individual lines and
events. Cancellation drops the outbound HTTP operation and clears readiness.
It cannot promise cancellation of computation inside a remote provider.
Remote model lifecycle operations cannot install or modify endpoint profiles.
Change local configuration and register a new immutable catalogue version when
the approved endpoint settings change. An optional locally approved `startup`
attachment can own a contained endpoint process; see
[locally supervised endpoint startup](../docs/worker-endpoint-startup.md) for the
profile shape, digest approval, lifecycle contract, and Windows rollout checks.
Omitting `startup` preserves API-only operation and existing profile digests.

For a Unix service account, the worker root may be its dedicated state directory
at `/var/lib/<service-name>` or a descendant. Set `HOME` to that direct state
directory, create it beforehand under the worker account, and keep it private
(0700, owned by the effective worker user). The shared `/var/lib` directory,
other service homes, symlinks, traversal, and system directories remain rejected.
The service state directory itself can be the worker root; ordinary user home
directories still require a dedicated subdirectory.

## Explicit multimodal operations

[The multimodal profile example](worker-openai-compatible.multimodal.example.json)
shows separate primary workloads. Replace the illustrative generation model
identities with models whose exact operation contracts you have tested. Upgrade
the master and workers together before enabling new capabilities.

A profile can independently declare `embedding`, `image-generation`,
`video-generation`, and `audio-speech`. `chat` is required only for text work;
`chat-stream` still requires `chat`. Set the local `workload` to the primary
manifest workload (`text`, `embedding`, `image`, `video`, or `audio`). Omitted
`workload` remains `text`. An endpoint with several capabilities can run each
corresponding workload through the same single non-GPU slot. The manifest
primary workload and inventory must match, and the scheduler checks the signed
capability for the actual job workload. Model catalogues report explicit signed
capabilities; `/models` provider flags and model names do not establish them.

| Capability | Client and upstream operation relative to the API base | Output |
| --- | --- | --- |
| `embedding` | `POST /embeddings` | Validated float embedding JSON; at most 8,192 finite values across a batch |
| `image-generation` | `POST /images/generations` | Owner-scoped durable media references, one to four images |
| `video-generation` | `POST /videos/generations`, then upstream `GET /videos/{id}` | Immediate client HTTP 202 with a scoped `forest-` handle; poll the client `GET /v1/videos/forest-{id}` for durable results |
| `audio-speech` | `POST /audio/speech` | Verified binary speech bytes with the correct audio media type |

Generation mappings are fixed in the binary; requests cannot select a URL,
headers, credential, alternate operation or provider. Endpoint video editing and
extension are rejected before admission. Transcription and translation are not
declared or synthesized: this contract supports speech generation only. Legacy
provider routes are unchanged. Speech accepts the existing request structure
with bounded nonempty input, optional voice, speed 0.25–4, and output `mp3`
(default), `wav`, `flac`, `aac`, `opus` or `ogg`. Raw PCM has no independently
verifiable container signature and is rejected. Endpoint images return JSON
media references to clients even when the upstream returns inline `b64_json`.
An explicit image `output_format` (`png`, `jpeg`, or `webp`) must match the
detected artifact format for binary, inline base64, and approved URL outputs.
Unsupported provider formats fail the attempt rather than count as successful
requested output; the worker never relabels, transcodes, or resubmits generation
to satisfy the format. Omitting `output_format` or setting it to `null` preserves
format detection from the returned bytes and validated media type.

Video upstream status responses must have the same finite alphanumeric/`_`/`-`
ID and a known status: `queued`, `pending`, `processing`, `in_progress`,
`running`, `completed`, `succeeded`, `failed`, `cancelled`, or `canceled`.
Successful outputs use `data:[{"url":"..."}]`, a top-level `url`, or
`output:{"url":"..."}`. Polling is bounded to 120 one-second intervals and the
job's lease/deadline. Unknown statuses, changed IDs, malformed outputs and
provider errors fail the attempt. The provider model field is optional for
standard image/audio responses; if present in JSON it must match a signed alias.
Embeddings and text still require model identity. For example, the requested
embedding `h/Qwen3-Embedding-8B` may have the explicit response alias
`Qwen3-Embedding-8B`; aliases are never inferred by stripping prefixes.

### Artifact origins and durable delivery

For URL outputs, add `artifact_origins` to the local profile, for example
`["https://media.example.com"]`. Entries are exact unique origins, including a
nondefault port where applicable; paths and wildcards are forbidden. The list,
primary workload and all other semantic settings are covered by the existing
profile digest and signed metadata. Existing text profile digests remain stable
when the new default fields are omitted. Recompute and re-sign when changing
capabilities or artifact origins.

Artifact downloads use a separate client without endpoint authorization,
redirects, cookies or environment proxies. Every resolved address must be public
and is pinned to that request, preventing DNS rebinding to private, loopback,
link-local, reserved or metadata destinations. HTTPS certificate and hostname
verification remain enabled. An explicitly approved loopback HTTP endpoint may download loopback artifacts
only when their allowlisted origin exactly matches that upstream. A different
loopback origin is rejected. Redirect targets are never fetched.

Upstream binary responses and decoded inline media are capped at 64 MiB per
artifact, checked for their expected media signature, hashed and written under
the fenced job/attempt output directory. Image/video JSON is bounded at 90 MiB
before decoding; generated bytes and base64 never travel over worker WSS.
Progress and verified receipt IDs are the only control-plane media payloads.
The existing authenticated upload grants, immutable S3/R2 objects, receipt
verification, owner authorization, daily media quota, cancellation and expired
session/lease rejection apply to audio as well as image/video. Speech waits for
a durable settled asset and proxies only that owner's verified bytes. Images and
video use the existing authorized `/v1/media/{asset_id}` delivery route.

Production media needs the existing storage settings: `MEDIA_STORAGE_BACKEND`
(`s3` or `r2`), `MEDIA_S3_ENDPOINT` (verified HTTPS), `MEDIA_S3_BUCKET`,
`MEDIA_S3_REGION`, `MEDIA_S3_ACCESS_KEY_ID`, and `MEDIA_S3_SECRET_ACCESS_KEY`.
Neither a local filesystem URL nor an arbitrary upstream URL is returned as a
durable asset. Local incomplete output files are removed after cancellation or
failure. A remote provider may continue computing after cancellation. To avoid
duplicating an unknown provider outcome, endpoint image/video/audio jobs have
one attempt and are not automatically resubmitted after failure or disconnect;
clients may resume the same job with `X-Forest-Job-Id` and the exact request.

Only declare generation capabilities after testing the actual provider route.
Presence in `/models`, a product name, or generic advertised media flags is
insufficient. An upstream unsupported-route error remains a failure; the worker
never reroutes generation to chat or silently substitutes another model.
