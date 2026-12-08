# Deploy the Forest master

Deploy one Rust `9r` master with PostgreSQL as the cluster authority. The Next.js
dashboard is embedded in the binary and does not need a separate Node service.
See [cluster security configuration](cluster-security.md) for the full environment
contract and secret settings.

Start with the [Forest documentation index](../docs/README.md) and
[configuration guide](../docs/configuration.md) for the private environment,
signing keys, local browser settings and complete first-worker sequence.

## Set the master environment

Set `HOST=0.0.0.0`, `PORT=20127`, `STANDALONE=1`, and a persistent `DATA_DIR`.
Set `DATABASE_URL` to a PostgreSQL URL with a DNS hostname and verified TLS. The
Rust PostgreSQL adapter uses WebPKI roots and checks the database hostname. It
rejects remote plaintext connections and untrusted certificate chains.

Use the external managed-Postgres URL on Render. Render's internal Postgres
connections use self-signed certificates, which cannot satisfy the adapter's
WebPKI verification. The external URL uses a DNS name and Render-managed TLS
certificate. Restrict database ingress to the deployment's required egress
addresses where the provider allows it. Do not place a database password in
`render.yaml` or a checked-in file.

Keep the master signing private key and other secret values in the deployment's
secret store. Do not copy worker credentials or database secrets into browser
configuration. Keep Telegram delivery disabled unless the master needs it.

Set `WORKER_RELEASE_BASE_URL` to a direct HTTPS release directory to enable the
dashboard's signed Windows worker update action. The directory must serve
`release.json`, `release.json.sig`, and `9r-windows-x64.exe` without redirects;
see [worker update setup and recovery](windows/README.md#master-controlled-in-place-worker-updates).
The master chooses these sources from its environment; dashboard users cannot
override them with an install script URL. Leave it unset to keep updates disabled.

## Deploy on Render

The root [`render.yaml`](../render.yaml) defines a paid `standard` Docker web
service, one instance, `/ready` health checks, and a persistent disk at
`/var/data`. It declares `DATABASE_URL` with `sync: false`, so Render prompts for
the secret outside the repository. The Blueprint also prompts for the optional
`WORKER_RELEASE_BASE_URL`; use the signed release directory described above.
Create a paid Render Postgres database in
the same region, then set the service secret to its external DNS URL. Do not
replace this value with a `fromDatabase` internal connection reference.

The disk keeps `DATA_DIR` across deploys. Render stops the old disk-backed
instance before it starts the replacement. The master is briefly unavailable
during the swap. The disk permits only one service instance, so do not enable
autoscaling or add another master. Render does not allow a custom shutdown
delay for a disk-backed service. The `/ready` check keeps a replacement from
receiving traffic before PostgreSQL ownership and recovery are ready.

This is a configuration guide. It does not mean that a Render service or
database has been deployed or tested.

With the repository's development dependencies installed, validate a Blueprint
against Render's current official schema before deployment:

```sh
curl --fail --location https://render.com/schema/render.yaml.json --output /tmp/render.yaml.schema.json
node scripts/validate-render-blueprint.mjs /tmp/render.yaml.schema.json render.yaml
```

## Run with Docker and PostgreSQL

Build the image from the repository root. UPX stays disabled unless you
explicitly enable it. When enabled, the image build verifies the compressed
binary with `upx -t`.

```sh
docker build -t forest-9r:VERSION .
docker volume create forest-master-data
```

Create `/etc/forest/master.env` outside the repository with `DATABASE_URL` and
the approved master-side secrets. Restrict that file to the service operator.
The database URL must use a verified DNS TLS endpoint. Then start one master:

```sh
docker run -d \
  --name forest-master \
  --restart unless-stopped \
  --init \
  --stop-timeout 30 \
  -p 127.0.0.1:20127:20127 \
  --env-file /etc/forest/master.env \
  --env HOST=0.0.0.0 \
  --env PORT=20127 \
  --env DATA_DIR=/app/data \
  --env STANDALONE=1 \
  --mount type=volume,src=forest-master-data,dst=/app/data \
  forest-9r:VERSION
```

Put a TLS reverse proxy in front of the loopback port and configure it for
WebSocket upgrades. Keep `DATABASE_URL` and all signing keys out of the proxy
and browser. Check `GET /ready` after the container starts.

The Docker health check runs `9r healthcheck`. When `DATABASE_URL` or
`POSTGRES_URL` is configured it probes `/ready`, so a PostgreSQL-backed
instance remains unhealthy until cluster ownership and scheduling recover.
Without either variable it probes `/api/health`, preserving gateway-only
operation. The master scheduler retries database and ownership failures with
bounded backoff and never takes the advisory lock from a live master.

### Replace the Docker container

The PostgreSQL advisory lock allows one live cluster master. Stop the current
container before starting a replacement that mounts the same data directory.
Keep the previous container and image available until the replacement passes
`/ready`.

```sh
docker stop --time 30 forest-master
docker rename forest-master forest-master-previous
docker run -d --name forest-master --restart unless-stopped --init --stop-timeout 30 -p 127.0.0.1:20127:20127 --env-file /etc/forest/master.env --env HOST=0.0.0.0 --env PORT=20127 --env DATA_DIR=/app/data --env STANDALONE=1 --mount type=volume,src=forest-master-data,dst=/app/data forest-9r:VERSION
curl --fail http://127.0.0.1:20127/ready
```

If the new container fails readiness, stop and remove it, rename the previous
container back to `forest-master`, and start that container. Remove the previous
container only after the new master passes its readiness and operator checks.
Never start both containers against the same PostgreSQL database or disk.

## Run on a VPS with systemd

Install the reviewed `9r` binary through your approved package process. Create
`/etc/forest/master.env` with the PostgreSQL URL and master-side secrets. Set
owner `root:forest-master` and mode `0640`. Create the service account and
directories through your host-management process. Adapt
[`9router-master.service`](systemd/9router-master.service) to those paths.

The service uses `KillMode=control-group`, so systemd stops the master and its
child processes as one cgroup. A Rust `Drop` handler cannot run after `SIGKILL`;
the cgroup still lets systemd terminate the process tree. The worker example
uses the same boundary. Read [Linux whole-tree cleanup](worker-runtime.md#linux-whole-tree-crash-boundary)
before deploying local inference workers.

Enable the reviewed unit only through the approved host procedure. Before each
VPS upgrade, stop the service and confirm it is inactive. Keep the old binary
for rollback, install the new binary atomically on the same filesystem, start
the service, then check `/ready`. If readiness fails, stop the new service,
restore the old binary, and start it again. Do not overlap masters during an
upgrade.

## Confirm deployment readiness

After any deployment, verify the following before directing workers to the
master:

1. `GET /ready` succeeds over the public TLS endpoint.
2. `GET /v1/models` returns the expected approved catalogue identities.
3. The admin workers view reports current heartbeats and no stale leases.
4. A small authorized job completes on the intended exact model identity.
5. PostgreSQL rejects a connection with an invalid certificate or wrong DNS
   hostname, and the master does not become ready with that database URL.

This deployment guide does not establish target-machine pre-login, DPAPI, GPU,
worker TLS or production storage acceptance. Verify the actual fleet, not an
assumed fourteen-machine count. Follow the
[cluster gateway acceptance checks](cluster-gateway-acceptance.md) and the
[Task 9 cluster acceptance runbook](cluster-acceptance.md) on the target fleet.
