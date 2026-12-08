# Install llama-server and register GGUF models

Forest's native llama.cpp integration starts an approved `llama-server` process on loopback, pins its executable and model files, and requires real GPU offload before reporting readiness. It serves text or embedding workloads. Image, video, and speech support are separate integrations; an OpenAI-style chat endpoint does not establish those capabilities.

The upstream project is [llama.cpp](https://github.com/ggml-org/llama.cpp), with [llama-server documentation](https://github.com/ggml-org/llama.cpp/tree/master/tools/server) and [published releases](https://github.com/ggml-org/llama.cpp/releases). Choose a specific compatible CUDA build, record its exact release, and review its provenance. This guide does not select an untested latest build for your fleet.

## 1. Provision the runtime distribution

Complete [worker enrollment](windows.md) first. Under the worker account, place the approved Windows x64 runtime distribution here:

```text
D:\ForestWorker\runtimes\llama.cpp\llama-server.exe
D:\ForestWorker\runtimes\llama.cpp\<matching runtime/CUDA DLLs>
```

Use the complete matching distribution, including any separately published matching CUDA runtime package. Do not copy only an executable if its release requires companion DLLs. Confirm the selected build supports the flags shown below. Check the publisher's signature/checksum through your trusted distribution process before extraction.

For an approved ZIP already downloaded to the PC, an extraction step is:

```powershell
$Root = 'D:\ForestWorker'
$Archive = 'D:\ApprovedDownloads\llama-runtime.zip'
Expand-Archive -LiteralPath $Archive -DestinationPath "$Root\runtimes\llama.cpp"
```

If the archive contains an extra top-level folder, place the files at the exact final layout above. Avoid junctions and symlinks. After reviewing the final files, record the executable digest and make its distribution files read-only:

```powershell
$LlamaExe = "$Root\runtimes\llama.cpp\llama-server.exe"
(Get-FileHash -LiteralPath $LlamaExe -Algorithm SHA256).Hash.ToLowerInvariant()
Get-ChildItem -LiteralPath "$Root\runtimes\llama.cpp" -File -Recurse |
    ForEach-Object { $_.IsReadOnly = $true }
```

The local approval pins the executable; matching DLL provenance remains the operator's responsibility. A checksum computed after download identifies the bytes but does not by itself establish that they came from the intended publisher.

## 2. Configure the approved executable

Stop the worker's task before editing `config\worker.json`. Merge this `llama` object into the existing file, replacing the digest/version placeholders:

```json
{
  "llama": {
    "executable": "runtimes/llama.cpp/llama-server.exe",
    "sha256": "<approved executable SHA-256>",
    "runtime_version": "<exact approved llama.cpp release>",
    "models": []
  }
}
```

An empty `models` list permits signed managed-model installation without duplicating each model in local configuration. `runtime_version` must exactly match the Forest model manifest. Optional fixed templates are:

```json
{
  "runtime_templates": {
    "llama_port": 8081,
    "comfyui_port": 8188,
    "max_context": 4096
  }
}
```

Restart the worker. It can connect with this empty runtime inventory while you register/install weights.

## 3. Register the model in Forest

In **Cluster → Security**, verify MFA. In **Models → Register a model or API integration**:

1. Choose **GGUF / ComfyUI model artifacts**.
2. Enter a model alias such as `local-text` and an immutable version such as `v1`.
3. Choose runtime **llama.cpp** and workload **text** or **embedding**.
4. Enter the exact runtime version from local configuration and the required VRAM in MiB.
5. Add the actual GGUF file's relative path, byte size, lowercase SHA-256, and repository source ID. For example, `model.gguf` and a source ID such as `weights`.
6. Select **Validate, sign and register**.

The master needs `WORKER_SIGNING_PRIVATE_KEY` for guided signing. Registration records an immutable exact model/version; it does not fetch the files or start the engine. Change the version when changing the approved content/runtime. Do not use safetensors or a repository URL as though it were a GGUF file.

## 4. Install to the selected data drive

For native managed models, the destination is fixed relative to the worker root:

```text
D:\ForestWorker\models\local-text\v1\model.gguf
```

Thus choosing `D:\ForestWorker` during enrollment chooses drive D for native model storage. An arbitrary `E:\Weights` alias does not redirect this native path. [Models and storage](../models.md) covers external libraries and independently managed engines.

Approve the artifact HTTPS prefix in master `MODEL_REPO_BASE_URL` and worker `lifecycle.repository_bases`. In **Deployments**, choose **Install model**, select the target workers and the exact registered model/version, and enter the approved download URL for each source ID. Review the canary/batch settings, confirm, and inspect each target result.

The signed installer stages, verifies, makes read-only, and atomically installs the files. It refreshes inventory but leaves a new managed version inactive. Continue with **Activate model** for that exact version. The worker changes the active pointer only after runtime readiness succeeds.

### Use a locally provisioned GGUF instead

If your trusted local deployment process already placed the file anywhere under `<root>/models`, add an explicit local model entry rather than also installing the same identity as a managed package:

```json
{
  "model_id": "local-text",
  "version": "v1",
  "file": "models/manual/local-text/model.gguf",
  "sha256": "<approved GGUF SHA-256>",
  "manifest_sha256": "<digest of the registered Forest manifest>",
  "workload": "text"
}
```

Place that object in `llama.models`, keep the file read-only, and restart the worker. The Forest catalog must contain the matching signed identity and manifest digest. Never configure the same model/version both explicitly and as a managed signed installation; the worker rejects that conflict.

## 5. Understand llama-server's catalog

In native mode, Forest passes one exact GGUF to `-m`. It then probes `/v1/models` to learn and bind the actual served identifier. There is no Ollama-style model library import, automatic folder scan, or background `ollama pull` step in this path. The Forest catalog provides the stable client name `cluster/local-text@v1`; the engine's model identifier is verified and rebound through that name.

The worker's fixed launch is equivalent to:

```text
llama-server.exe -m <absolute approved GGUF> --host 127.0.0.1 --port 8081 -ngl 99 -c 4096 --parallel 1
```

Embedding profiles append `--embedding --pooling mean` and must pass an embedding readiness request. A custom context or port comes from `runtime_templates`; arbitrary runtime flags are not accepted through a job or deployment. Use an [approved endpoint integration](../integrations.md) when you need an engine with a different owner-managed command line.

## 6. Verify background startup and inference

With the startup task running and an active model selected, inspect **Fleet** for current heartbeats, healthy runtime, and that exact loaded model. Readiness requires all of:

- Successful `/health` and exact `/v1/models` discovery.
- Positive `offloaded X/Y layers to GPU` evidence from the runtime.
- A measured increase in GPU VRAM usage.
- For embeddings, a valid bounded vector result from `/v1/embeddings`.

An open process, HTTP listener, or `nvidia-smi` alone is insufficient. Native CPU fallback fails. Submit a small real request through Forest and inspect **Jobs**. Reboot and verify again without opening a console or browser on the worker.

One worker executes one inference attempt at a time. Switching to a ComfyUI model stops the previous native runtime; cancellation/disconnect may also stop it before later warmup. See [runtime details](../../deploy/worker-runtime.md) and [operations](../operations.md).
