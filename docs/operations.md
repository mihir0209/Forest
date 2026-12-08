# Operate and recover a Forest fleet

Use the dashboard for routine administration and retain each deployment/job ID when investigating a failure. The master is the durable authority; worker process liveness, connection, runtime health, and successful inference are separate observations.

## Check the system in order

| Check | What it establishes |
| --- | --- |
| Master `GET /ready` | PostgreSQL, ownership, and startup recovery are ready |
| Worker task/service state and `worker status` | Supervisor/instance-lock state only |
| Fresh **Fleet** heartbeat | Current authenticated worker session is reaching this master |
| Verified inventory and runtime healthy | Exact configured model/API passed its readiness checks |
| Loaded-model snapshot | Exact native identity is currently loaded; zero/one per worker |
| Completed small job | The intended request and output path worked on that configuration |
| Logged-out reboot check | Real startup/account/credential/driver recovery worked on that machine |

Do not treat a successful installer exit, catalog row, TCP listener, or stored file receipt as proof of the later stages.

## Reconnection and master recovery

Workers send heartbeats every five seconds. A twenty-second stale window fences unavailable sessions. Reconnect uses exponential backoff with randomized delays between one and sixty seconds; a stable session resets its failure history. DNS/TLS is validated again, so the master's public name can keep working across address changes without static worker IPs.

After authentication, the worker registers current inventory and reconciles durable operation observations. A replacement session fences old-socket frames. Interrupted inference streams do not resume token generation from a journal. The master reconciles interrupted attempts and resource leases before scheduling, and prefers the exact model's already loaded weights. Capacity remains reserved until acknowledged cleanup or safe expiry; reconnect does not create a second slot.

If the database or master ownership is unavailable, `/ready` fails and cluster scheduling stops. Recovery retries with backoff. Restore the dependency and inspect readiness; do not start a second master to bypass the live-owner lock. Existing noncluster provider routing retains its own failure behavior.

Native runtimes are stopped on disconnect/cancellation where required to release the old attempt. A new connection rechecks/warmups eligible active state. Locally supervised endpoint children have their own lifetime and can be reused across reconnect; readiness is still reprobed.

## Drain and maintain a worker

1. Verify admin MFA in **Security**.
2. In **Deployments**, choose **Drain** for the selected worker and review/confirm the operation.
3. Check active jobs and leases until the worker is idle. Drain prevents new admission; do not assume it cancels existing work.
4. Stop the whole scheduled task or systemd service before changing configuration, replacing runtimes, or doing OS maintenance.
5. Start the same supervisor, check the new session/runtime, then issue **Resume**.

Use the job's **Cancel** action when you intend to stop an active request. Cancellation aborts its stream and initiates runtime/process cleanup. Resource reuse waits for the protocol's cleanup/lease conditions. A remote provider can continue its own computation after the worker disconnects; Forest cannot promise provider-side cancellation or refunds.

## Choose the right restart

| Action | Behavior |
| --- | --- |
| Restart model | Stop/reprepare the selected native runtime and prove health again |
| Restart worker (`RESTART_AGENT`) | Reload worker configuration/credential, journal and runtime subsystem, then authenticate/register/reconcile a fresh session |
| Restart scheduled task/systemd service | Stop and relaunch the OS process tree |
| Reboot the PC | Exercise OS startup, account policy, DPAPI where applicable, driver/network availability |

`RESTART_AGENT` reports `restart_mode: worker_subsystem` and `os_process_restarted: false`; it does not change the PID by itself. Its success is recorded after replacement-session reconciliation and redispatch. Invalid replacement configuration produces a durable failure and needs local repair. The service/task supplies recovery if the native process exits.

On Windows, stop the whole known task/tree intentionally. Killing only `9r.exe` allows the wrapper to restart it after sixty seconds. On Linux, use the [systemd cgroup boundary](workers/linux.md) so abrupt worker death cannot leave an inference descendant behind.

## Roll out models or commands

Choose one worker, explicit workers, a LAN group, or the fleet. Use a canary and small batches; inspect the canary result before proceeding. The master signs each target's operation, including its exact identity, local approval and expiry. A failed canary or reached failure threshold pauses the rollout. Offline targets remain pending until reconnect, cancellation, or expiry.

Use **Resume** only after investigating a paused rollout; a failed canary needs a new deployment. **Cancel** stops pending dispatch and fences running targets. It does not reverse already completed file changes or command side effects. Keep the preceding immutable model version installed while validating a replacement, then activate it again if rollback is needed.

Model files and package libraries have different removal semantics. [Model lifecycle](models.md#roll-out-unload-or-remove-a-model) removes approved native managed versions. It is not a remote arbitrary-directory delete operation.

Command results contain bounded exit status, timeout, output and duration. A completed duplicate operation replays its receipt. `interrupted_unknown` means execution may have caused side effects before its result became durable; automatic command retry is disabled. Inspect the target before deliberately creating a new operation.

## Update workers

1. Publish the reviewed Windows binary, exact release manifest and detached signature in an immutable direct-HTTPS directory. Verify them independently with the trusted key.
2. Set master `WORKER_RELEASE_BASE_URL` to that directory and restart the master if its environment changed. The release key must match the workers' pinned deployment key.
3. Confirm workers use the current managed launcher. If needed, stop a worker and run `worker repair-launcher` under its enrolled account, then restart the same task.
4. Verify MFA, open **Deployments → Update worker binary**, select a canary/batch, review and confirm.
5. Inspect the canary's new binary digest/registration result. Separately verify its heartbeat, runtime health and real job before expanding the rollout.

The worker stages and verifies files before replacement. Its launcher retains a previous executable and durable failure/rollback receipts. If a replacement cannot start or reconnect, restore the retained executable locally under the original account and start the existing task. Keep the backup until runtime verification passes. See [the update/handoff contract](../deploy/windows/README.md#master-controlled-in-place-worker-updates) before manual recovery.

An agent update does not upgrade CUDA, Python, llama.cpp, ComfyUI, workflows, models, or launchers. In-place `UPDATE_AGENT` currently supports Windows only; Linux upgrades use the stopped service and host's package process. The old generic `9r update` command is not the signed fleet rollout flow.

## Update and back up the master

Stop the old master before starting its replacement. Preserve PostgreSQL, `DATA_DIR`, `JWT_SECRET`, `FOREST_MFA_KEY_B64`, and deployment signing keys. Keep a matching previous binary/image and database backup. Additive migrations do not guarantee that every old binary is compatible with a newer database; validate the rollback plan against the exact revisions.

Back up PostgreSQL with the database provider's tested backup/restore procedure. Retain worker roots/configuration/journals according to the host owner's policy, but do not copy DPAPI credentials between accounts or machines. Keep media objects while grants/assets/signed URLs can reference them. Remote object cleanup is an operator responsibility, not an automatic worker delete feature.

After restore, start one master, check `/ready`, inspect session fencing and target/job states, then admit workers and run a small request. An untested backup file is not a demonstrated restore.

## Retire a machine

Drain, wait for idle, stop its whole supervisor, then revoke its worker credential at the master. Revocation fences the session. Remove automatic startup and delete local files only under the host owner's intended retention policy. Master revocation alone does not uninstall engines or erase a PC.

Use **Audit** for actor/action/outcome/correlation IDs, **Jobs** for attempts/events, and **Deployments** for per-target receipts. Native runtime logs are bounded/redacted; startup logs rotate separately. Collect only the relevant sanitized evidence. See [troubleshooting](troubleshooting.md) for failure-specific checks.
