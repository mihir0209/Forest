# Download, register, activate, and sync models

A Forest model setup has three independent parts. Keeping them explicit prevents a successful download from being mistaken for available inference.

| Part | Stored information | What makes it usable |
| --- | --- | --- |
| Files/package | Repository revision, paths, lengths, hashes, download recipe, physical location | A verified download or LAN copy |
| Forest catalog | Exact `model_id`, immutable `version`, workload, runtime, signed manifest digest | Registration and matching verified worker inventory |
| Engine catalog/loaded model | llama-server's exact served identity, ComfyUI checkpoint paths/workflow, or another engine's API identity | Engine-specific configuration plus readiness/activation |

The public inference name is `cluster/<model_id>@<version>`. A registered model can be offline, not installed, drained, unhealthy, or busy. Use the availability explanation and per-worker inventory rather than assuming every catalog row can run immediately.

## Choose where bytes will live

| Need | Configuration | Example final path |
| --- | --- | --- |
| Native Forest-managed inference | Choose the worker root at enrollment; signed installs use its `models` tree | `D:\ForestWorker\models\local-text\v1\model.gguf` |
| Stored package on the worker data drive | Storage alias `models` mapped to `models` | `D:\ForestWorker\models\documents\granite-source` |
| Stored package on a different drive | Storage alias `library` mapped to an absolute approved path | `E:\ForestModels\documents\granite-source` |
| Independently managed inference engine | Its owner chooses its model folder and configures the engine; Forest approves its API profile | Owner's configured absolute path |

Forest's native llama/ComfyUI file configuration does not accept arbitrary absolute model paths outside `<root>/models`. A storage alias records a library destination; it does not automatically redirect inference paths, import a model into Ollama, generate a ComfyUI workflow, or convert safetensors into GGUF. Use a native signed install or an owner-managed endpoint as appropriate.

## Configure custom storage once per worker

Stop the worker's task/service before editing. Merge this section into its existing `config/worker.json`:

```json
{
  "lifecycle": {
    "repository_bases": ["https://huggingface.co/"],
    "max_bytes_per_second": 33554432,
    "max_storage_bytes": 1099511627776,
    "storage_roots": {
      "models": "models",
      "library": "E:\\ForestModels"
    }
  }
}
```

Create the external folder as a dedicated private directory accessible to the worker account. The sample limits are 32 MiB/s and a 1 TiB storage budget; choose limits that fit the machine. Restart the worker and inspect its advertised aliases in **Models → Download targets**.

Storage roots cannot overlap each other, worker control directories, or unsafe paths. Paths reject traversal, symlinks, and Windows reparse points. A remote operator chooses an approved alias and a relative subdirectory; the dashboard cannot grant itself a new drive or arbitrary file path. Linux service sandbox permissions must also allow writes to that folder.

## Download a Hugging Face repository through the master

For example, store [Granite Docling](https://huggingface.co/ibm-granite/granite-docling-v2-500m) without starting inference:

1. Verify MFA in **Cluster → Security**.
2. Open **Models → Store and sync model files** and choose **Hugging Face repository**.
3. Enter `ibm-granite/granite-docling-v2-500m` as the repository, not its web URL.
4. Enter a supported branch, tag, or commit, or leave revision blank to resolve `main` to an immutable commit.
5. Select **Prepare verified recipe** and review the listed files, hashes, and total bytes.
6. Select the first target worker. Choose destination alias `library` and relative directory `documents/granite-source`.
7. Select **Download through master**, then open its deployment result.
8. Confirm the successful receipt's absolute path, file count, transferred bytes, and verification time.

The master signs the requested operation; the **worker** downloads from the approved source. The files do not flow through the master's job WebSocket. The importer excludes documentation/images, allows at most 128 artifact files, and requires publisher SHA-256 metadata for large files. Gated repositories and interactive Hugging Face login are not supported by this importer. Revisions containing unsupported path/name syntax must be selected by an accepted immutable commit or provided as an approved custom recipe.

Granite Docling's safetensors/config files are a stored package, not a llama.cpp GGUF. Running them requires an appropriate independently configured engine. This download flow makes no inference claim.

## Download custom model files

1. Set master `MODEL_REPO_BASE_URL` to the approved HTTPS repository prefix.
2. Add that prefix to each target's `lifecycle.repository_bases` and restart the affected processes.
3. In **Models**, choose **Custom HTTPS files**.
4. Enter a package name, immutable package version, and each artifact's relative path, exact URL, byte length, and lowercase SHA-256 from a trusted source.
5. Prepare the recipe, select workers/alias/directory, and download.

Do not use a repository landing page as an artifact download URL. Repository origin/path restrictions also apply across redirects. Unsupported file types, embedded URL credentials, unapproved sources, and escaping paths fail validation. Secret-bearing URLs are capabilities; keep them out of screenshots and support messages.

## Reuse a saved recipe

After a download deployment is created, **Saved recipes** lets you load its exact file list and repeat the provider download on another machine. Select that worker and its destination first, then choose **Repeat download**.

An existing destination is reused only after its recipe, lengths, and hashes match. Different contents at that directory are rejected. Choose a new relative directory for a different version instead of overwriting an immutable copy.

## Sync verified files over LAN

Enable `lan_sync` in both workers' local configuration, using each worker's own private address:

```json
{
  "lan_sync": {
    "bind_addr": "192.168.1.20:20130",
    "advertised_addr": "192.168.1.20:20130",
    "certificate_path": "config/lan-sync.der",
    "private_key_path": "config/lan-sync-key.der"
  }
}
```

The second worker might use `192.168.1.21:20130`; do not copy the first worker's address or private TLS key. Restart both workers. Each creates and retains its local TLS identity. Approve an inbound TCP rule for port 20130 restricted to the trusted private subnet on each participating host. Do not expose this listener publicly.

Then:

1. Load the saved recipe from the successful first-worker download.
2. Under **Direct LAN sync of this package**, choose the first worker's verified source location.
3. Choose the second worker as destination and set its approved destination alias/directory.
4. Choose **Sync verified bytes over LAN**.
5. Inspect the result for `source_worker_id`, the resolved destination, verified files, and transferred bytes.

This copies actual verified bytes from worker to worker; it does not use a fresh provider download. Signed authorization binds the package, source path, destination private IP, TLS identity, and expiry. The destination verifies every length/hash before recording success. A grant can authorize multiple bounded file requests until expiry; it is not consumed by its first request.

Both workers need routed private connectivity. Wi-Fi must permit peer traffic; guest-network/client isolation often prevents it. Separate sites need a private VPN/overlay or a repeat provider download. WSS control works behind CGNAT without hole punching, but does not create a private file-transfer route across unrelated ISP networks. LAN addresses must remain current, using DHCP reservations or updated config. A distinct LAN bandwidth-control setting is not implemented.

## Find the saved location on disk and in PostgreSQL

Every successful stored package records:

- `<destination>/forest.package.json`: the immutable package recipe.
- `<worker-root>/state/model-locations.json`: the absolute location and transfer provenance.
- `<worker-root>/state/operations.sqlite`: durable operation and location receipt.
- PostgreSQL `model_packages` and `model_locations`: the master's saved recipe and verified location receipt.

Use **Verified stored locations** or the deployment result to inspect them. These records describe the last successful verification; out-of-band file deletion or replacement still needs investigation. Do not edit the JSON/SQLite receipt to declare an unverified copy valid.

## Make the downloaded model serveable

For native GGUF inference, follow [llama.cpp registration/install/activation](workers/llama-cpp.md). llama-server loads the explicit GGUF and exposes its exact identity through `/v1/models`; it does not scan the storage library as a catalog.

For native ComfyUI, use its signed checkpoint install, exact `extra_model_paths.yaml`, and approved API workflow as described in [ComfyUI](workers/comfyui.md). Downloading a checkpoint does not create these settings.

For another framework, configure its actual model path/catalog under the worker account, then register an [OpenAI-compatible endpoint](integrations.md). A command profile can run the owner's approved import/configuration command; generic downloads cannot know every engine's catalog format.

## Roll out, unload, or remove a model

In **Deployments**, select the exact registered model/version and an operation:

| Operation | Effect |
| --- | --- |
| Install model | Download and verify signed files into the native managed location; new managed versions remain inactive |
| Activate model | Prove readiness, then update the selected native model pointer |
| Restart model | Stop/reprepare the selected runtime and recheck readiness |
| Unload model | Stop the loaded model and update native activation state |
| Delete model | Remove the approved managed version after it is unloaded; does not uninstall a runtime or delete an arbitrary external library |

Use a canary first and review per-worker results before continuing a large rollout. An immutable version cannot be overwritten with different content. Retain the previous model version while validating a replacement; reactivate it for rollback if still installed and compatible. Endpoint settings remain local and cannot be modified by remote native model lifecycle operations. See [the signed lifecycle contract](../deploy/model-lifecycle.md) for exact behavior and API limits.
