# Run a Linux worker

Use a trusted native `9r` binary and an unprivileged account with a private data directory. Linux supports the same outbound WSS control, approved endpoint profiles, signed downloads, commands, and LAN sync. The native ComfyUI supervisor currently expects the Windows-style `python_embeded/python.exe` layout; use an approved API integration for a separately managed Linux framework.

## Enroll under the service account

For a regular user, choose a dedicated directory under that user's home. For a system service, use a direct private state directory such as `/var/lib/forest-worker`, owned by the worker user and mode `0700`. Set that account's `HOME` to the same state directory. Do not set `HOME=/var/lib`, use another user's home, or enroll as root and copy its credential afterward.

After the host administrator has created the account/directories and installed `/usr/local/bin/9r`, run these commands **as the worker account** with `HOME=/var/lib/forest-worker`:

```sh
9r worker init --worker-id pc-linux-01 --control-url wss://forest.example.com/ws/v1/workers --root /var/lib/forest-worker
```

Enter the fresh enrollment token at the prompt. Provision the trusted deployment public key as `/var/lib/forest-worker/config/deployment-public.pem` and keep it private/owned by the account. Worker credentials on Unix use private owned files; DPAPI is Windows-specific. Configure the runtime or endpoint using the [model](../models.md) and [integration](../integrations.md) guides.

## Install the supervisor

Adapt [`deploy/systemd/9router-worker.service`](../../deploy/systemd/9router-worker.service) to your installed binary/account. Its inherited filename does not change its Forest purpose. Ensure the service's effective `HOME` is the private state directory; add `Environment=HOME=/var/lib/forest-worker` to the reviewed unit if the service environment does not already supply it.

The unit provides `Restart=on-failure`, a five-second restart delay, bounded restart rate, `KillMode=control-group`, `SendSIGKILL=yes`, and a ten-second stop timeout. These settings contain the worker **and its children**. A Unix process-group cleanup handler cannot execute if the worker itself is SIGKILLed.

After installing the reviewed unit as `/etc/systemd/system/forest-worker.service`, the host administrator can enable it:

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now forest-worker.service
sudo systemctl status forest-worker.service
sudo journalctl -u forest-worker.service -n 100 --no-pager
```

Keep `StateDirectoryMode=0700`. The default systemd state-directory mode can fail the worker's privacy checks. The example's filesystem sandbox allows writes only under `/var/lib/forest-worker`; approve additional `ReadWritePaths` and appropriate host permissions if you add an external storage alias. A path configured in JSON does not override the OS sandbox.

`9r worker install-service` and `uninstall-service` are Windows helpers. `9r service install` is the older gateway user-service helper; it does not install this worker service.

## Operate and verify

Check `/ready` on the master, then the worker's fresh heartbeat and exact model inventory in **Fleet**. Run a small real job. Reboot, kill a contained runtime during a deliberate recovery check, and exercise a master outage to verify the target host's behavior. Use `systemctl stop forest-worker.service` for an intentional stop, rather than killing only one process.

Native llama.cpp still requires GPU/offload evidence. CPU inference belongs behind a separately approved endpoint profile. [Operations](../operations.md) explains reconnect, recovery, and the difference between subsystem restart and OS process restart. Signed in-place `UPDATE_AGENT` replacement is currently Windows-only; upgrade Linux binaries through the host's package/service process with the service stopped.
