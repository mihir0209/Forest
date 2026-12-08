# Run the Forest master with Docker

Docker runs one Rust `9r` master containing the dashboard, REST/SSE APIs and worker WebSocket hub. PostgreSQL is the cluster authority. PC workers and inference engines run on their own machines; this master image does not install CUDA, llama-server, Python or ComfyUI.

See [master deployment](deploy/master-deployment.md) for Render/VPS alternatives, database TLS and upgrade recovery. Start with the [environment template](.env.example) and [configuration guide](docs/configuration.md).

## Build or select an approved image

Build from the reviewed Forest revision at the repository root:

```sh
docker build -t forest-9r:VERSION .
```

Replace `VERSION` with the version/revision being deployed. The root `Dockerfile` builds fresh Next.js assets, embeds them in a static Linux Rust binary and uses a distroless nonroot runtime (UID/GID 65532). UPX is disabled by default. The alternate `Dockerfile.distroless` has different compression behavior; it is not necessary for this setup.

For a published image, use an approved Forest release source and verified image digest. Existing 9Router registry names and mutable `latest` tags do not independently establish which Forest code or signed Windows worker release they contain. This guide does not assert a currently published Forest image or an image-size/performance result.

## Configure PostgreSQL and private environment

Create `/etc/forest/master.env` outside the repository, restrict access to the operator and set the required values from `.env.example`. Use a trusted DNS/TLS PostgreSQL endpoint for a remote database. Do not disable certificate validation to use an internal/self-signed managed-database endpoint. Preserve the session secret, MFA encryption key and deployment signing key across container replacement.

Set the exact public HTTPS origin in `ALLOWED_ORIGINS`. Configure model/release repository settings and optional private media storage/Telegram when those features are needed. An environment file is supplied by Docker; the native binary does not automatically load a file named `master.env`.

## Start one master

```sh
docker volume create forest-master-data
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

Use a TLS reverse proxy in front of the loopback port. It must preserve the intended Host, forward WebSocket upgrades and allow long-lived SSE responses without response buffering. Idle/read timeouts must allow worker control heartbeats and the intended request lifetime. Workers connect outward to `wss://PUBLIC_HOST/ws/v1/workers`. Permit access only from the intended networks where appropriate.

A new Docker-managed volume is populated from the image's writable data directory. If using a host bind mount instead, create it with ownership writable by UID/GID 65532 through your host's normal administration procedure. Do not repair permission failures by changing the image to root or making secret directories world-writable.

## Verify and operate

```sh
curl --fail http://127.0.0.1:20127/ready
docker inspect --format '{{.State.Health.Status}}' forest-master
docker logs --tail 100 forest-master
```

The image health check runs `9r healthcheck`. With PostgreSQL configured, it probes `/ready`; otherwise it checks gateway `/api/health`. Cluster readiness requires completed database ownership/recovery, not only an open listener. `--restart unless-stopped` restarts an exited container; an unhealthy-but-running container is not automatically restarted by that Docker policy. Monitor readiness and restore its failed dependency deliberately.

After readiness, enroll a worker and run a small real job. Check the public HTTPS endpoint too. The master passing health does not prove GPU inference, Windows startup or production media delivery.

## Replace and roll back

Stop the old container before starting another master against the same database/data directory. Keep its image and a tested database backup. Preserve the named volume and private environment. Use the [replacement procedure](deploy/master-deployment.md#replace-the-docker-container), check `/ready` and a real job, then retire the old container only when the replacement is accepted.

Do not overlap two masters during a rolling upgrade. The PostgreSQL ownership lock rejects a live competitor; it is not an active-active deployment mechanism. Validate database compatibility before rolling an old binary back after migrations.

## Existing Compose and Kubernetes files

The root `docker-compose.yml` and `deploy/k8s/` describe older gateway deployment profiles, including primary/replica or multiple-replica assumptions. They are **not supported Forest cluster recipes as checked in**. Do not use their old health probes, static database settings or autoscaling defaults for a Forest master. The documented paths are one Docker master, one Render service, or one VPS service with PostgreSQL. Migrating those legacy orchestration files is separate from this documentation change.
