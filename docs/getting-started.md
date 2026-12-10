# Bring up your first Forest cluster

The first useful milestone is one master that passes `/ready`, one connected worker, and one exact registered model that completes a job. Add machines by repeating enrollment; Forest has no special fourteen-machine deployment mode.

## 1. Choose the execution arrangement

| Arrangement | Machine requirements | What Forest proves |
| --- | --- | --- |
| Native llama.cpp | Approved CUDA llama-server distribution, NVIDIA GPU/driver, GGUF weights | File pins, loopback health, exact model identity, positive GPU offload and VRAM evidence |
| Native ComfyUI | Approved Windows-style embedded Python/ComfyUI tree, NVIDIA GPU/driver, approved workflow and checkpoint | File pins, CUDA readiness, successful workflow warmup and VRAM evidence |
| OpenAI-compatible endpoint | A reachable approved loopback HTTP or verified HTTPS API, exact model ID, protected credential | API identity/capabilities and bounded valid responses; no physical GPU claim |
| Stored files only | Disk space, approved HTTPS source, worker enrollment | Recipe, byte lengths, hashes, and stored location; no inference claim |

Use an endpoint integration for CPU-only engines or other frameworks. The native GPU paths intentionally fail when GPU readiness cannot be proved. Downloading a CPU-capable model does not change that policy.

## 2. Prepare the master

1. Choose a stable DNS name and public TLS endpoint, such as `https://forest.example.com`. The corresponding worker control URL is `wss://forest.example.com/ws/v1/workers`.
2. Obtain a trusted Forest binary or [build it with the embedded dashboard](development.md).
3. Provision PostgreSQL. Use a verified DNS/TLS connection for a remote database; use a disposable loopback database only for local development/testing.
4. Copy [`.env.example`](../.env.example) to a private environment file outside the repository. Set `DATABASE_URL`, `JWT_SECRET`, `INITIAL_PASSWORD`, `FOREST_MFA_KEY_B64`, and `ALLOWED_ORIGINS`. Configure the signing key before model registration and deployments. See [configuration](configuration.md).
5. Deploy **one** master using [Render, Docker, or systemd](../deploy/master-deployment.md). The environment file must be supplied by the supervisor or container runtime; do not assume `9r` automatically reads a file named `master.env`.
6. Check `GET /ready`. A successful gateway `/api/health` alone does not establish cluster readiness.

The master initializes additive PostgreSQL migrations and recovers interrupted sessions/leases before admitting cluster work. Preserve both PostgreSQL and the master's persistent data/key material across upgrades.

## 3. Sign in and prepare administration

Open the master dashboard using the exact origin you configured. Sign in using the initial dashboard password or a provisioned account. Open **Cluster → Security**, choose **Create authenticator enrollment**, save the secret in your TOTP app, and verify the first code. Dashboard sessions last 48 hours. Authenticator verification enables sensitive operations for up to 48 hours from verification, capped by that session’s expiry. The dashboard displays the server-provided expiry.

Use **Cluster → Users** to create separate accounts and roles. Avoid sharing one administrator identity among operators. [Accounts and Telegram](access-and-telegram.md) explains permissions and recovery.

## 4. Enroll the first worker

1. In **Cluster → Fleet**, choose a unique ID and select **Create enrollment token**. The one-time token expires after fifteen minutes. Re-enrolling an existing ID revokes that worker's previous credentials and session.
2. On the target machine, use the intended standard worker account and a dedicated private root. Example: `D:\ForestWorker` on Windows.
3. Follow the [Windows setup](workers/windows.md) or [Linux setup](workers/linux.md). For a previously trusted local binary, the basic command is:

   ```powershell
   .\9r.exe worker init --worker-id pc-office-01 --control-url wss://forest.example.com/ws/v1/workers --root D:\ForestWorker
   ```

4. Enter the enrollment token at its protected prompt. Install the trusted `config/deployment-public.pem` through the administration channel; `worker init` does not download it.
5. Start the worker and check **Fleet** for a fresh heartbeat. An empty connected worker is valid and cannot yet accept inference.

Workers make outbound WSS connections, so NAT/CGNAT needs no port forwarding. Direct model sync has separate [LAN connectivity requirements](models.md#sync-verified-files-over-lan).

## 5. Add storage and inference

Choose the storage strategy before downloading large weights:

- Native managed models use `<worker-root>/models/<model_id>/<version>/`. Put the worker root on the intended data drive.
- Stored packages may use a locally approved alias pointing to a separate directory or drive.
- An externally managed API service may keep its own absolute model paths; its owner configures that engine's catalog.

Follow [models and storage](models.md), then the selected [llama.cpp](workers/llama-cpp.md), [ComfyUI](workers/comfyui.md), or [endpoint](integrations.md) guide. Register the exact model/version in Forest. Install its artifacts or approve its endpoint profile, then activate it and wait for healthy inventory.

## 6. Submit and inspect a real job

In **Cluster → Chat**, select an available exact model and submit a small request. In **Jobs**, inspect its attempt, event timeline, and returned output. A model's presence in a catalog is not an inference result. For an API client use the master base URL ending in `/v1`, its provisioned API key, and `cluster/<model_id>@<version>`.

Exercise only the modalities you intend to deploy and pay for. Image/video/speech generation also requires master media storage and an actually supported engine or endpoint capability. See [API flows](api.md).

## 7. Verify unattended operation

Register the worker startup task/service, start it deliberately, and verify the master heartbeat and runtime readiness again. Reboot once and check it from the master without signing in to the worker. Check recovery after a runtime crash and a master outage. [Operations](operations.md) separates registration, process liveness, connection, readiness, and successful inference so each can be verified independently.
