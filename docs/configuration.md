# Configure the master and workers

Keep one root [`.env.example`](../.env.example) as the environment reference. Copy it to a private file outside the repository and fill the required values. Supply that file through Docker `--env-file`, systemd `EnvironmentFile`, or your hosting service's secret settings. The native process reads its environment; there is no documented automatic `master.env` loader or `9r serve --env-file` option.

Master environment, worker JSON, and engine configuration have different owners. A master environment variable cannot approve a new executable or drive on somebody else's PC.

## Required master settings

| Setting | Configure it for |
| --- | --- |
| `DATABASE_URL` | Cluster PostgreSQL database; remote connections need verified DNS/TLS. `POSTGRES_URL` is a compatibility alias. |
| `HOST`, `PORT` | Listener address; use `0.0.0.0` inside a container and expose it through HTTPS. Default application port is 20127. |
| `DATA_DIR` | Persistent master files; use a mounted directory and preserve it across deployments. |
| `STANDALONE=1`, `EMBED_UI=true` | One Rust server with the embedded dashboard. |
| `JWT_SECRET` | Stable, independently generated high-entropy session-signing secret. |
| `INITIAL_PASSWORD` | Explicit bootstrap dashboard password, at least 12 bytes and not a placeholder. An existing secured stored credential takes precedence. |
| `FOREST_MFA_KEY_B64` | Exactly 32 random bytes, base64 encoded; preserve it to decrypt enrolled authenticators. |
| `FOREST_AUTH_MODE` | `mfa` by default. Explicit `password` allows sensitive dashboard actions after login without MFA, subject to the existing role and session checks. |
| `ALLOWED_ORIGINS` | Exact browser origins, comma-separated, such as `https://forest.example.com`. |
| `AUTH_COOKIE_SECURE=true` | Production HTTPS cookie behavior. |

Generate independent values with an approved password manager or trusted local tool. For example, `openssl rand -hex 32` produces a session-secret candidate and `openssl rand -base64 32` produces an MFA encryption-key candidate. Store their outputs privately, not in an issue, terminal recording, or checked-in file.

Use one live master per database. A second master cannot take ownership from a live owner. `/ready` checks PostgreSQL and completed cluster recovery; `/api/health` alone is insufficient.

`FOREST_AUTH_MODE` applies to PostgreSQL cluster sessions. Omit it or set exactly `mfa` to require authenticator verification for sensitive actions; opt in to `password` to make authenticators optional. Other values, including an empty value, reject startup. Restart the master after changing it. Both modes keep persisted 48-hour sessions, endpoint role checks, browser Origin/CSRF, signing, worker authorization and exact operation confirmations. Static API tokens do not gain sensitive-action authority in password mode. A real MFA verification lasts up to 48 hours, capped by session expiry; password mode uses session expiry for its effective allowance and does not fabricate MFA verification. Manage up to ten separately named authenticators, including pending entries, under **Security**; see [accounts and Telegram](access-and-telegram.md).

## Local browser access over HTTP

For an intentionally local development master, override **all** of these values together:

```dotenv
HOST=127.0.0.1
PORT=20127
NODE_ENV=development
AUTH_COOKIE_SECURE=false
AUTH_COOKIE_INSECURE_LOCAL_DEV=true
ALLOWED_ORIGINS=http://localhost:20127,http://127.0.0.1:20127
```

Keep the PostgreSQL and secret settings too. These flags are for loopback development. Production should use the default secure cookies and public HTTPS. Origins do not include paths, trailing slashes, wildcards, or credentials. Preserve the original host through a trusted reverse proxy. Browser mutations need the session's CSRF token; changing cookies or adding a bearer header does not disable that requirement.

## Deployment and release signing

Guided model registration and lifecycle operations require the master's `WORKER_SIGNING_PRIVATE_KEY`. It is an Ed25519 PKCS#8 key accepted by `ring`, supplied as base64 DER or PEM. `WORKER_SIGNING_PUBLIC_KEY` may be supplied too and must match; a public key alone permits verification of advanced externally signed operations, not guided signing.

Every worker pins the matching **public** SPKI PEM at `<root>/config/deployment-public.pem`. Provision it through a trusted channel and check its independently supplied fingerprint. Private signing keys stay on the master or approved signing system.

The master uses `ring`'s PKCS#8 parser, which checks the embedded public key. A minimal private-key-only PKCS#8 export from another tool may fail with `Invalid Ed25519 PKCS8 private key`. The following administrative script creates a matching set, including a PKCS#8 v2 master key. Run it on a trusted administration machine, outside the repository, with an absolute new private directory you control. Node.js is needed for this key-generation example only, not for a deployed master.

```sh
node --input-type=module - /secure/forest-trust <<'NODE'
import fs from 'node:fs';
import path from 'node:path';
import { randomBytes, createPrivateKey, createPublicKey, createHash } from 'node:crypto';

const directory = path.resolve(process.argv[2]);
fs.mkdirSync(directory, { mode: 0o700 }); // Refuse to overwrite an existing key set.
const seed = randomBytes(32);
const privateKey = createPrivateKey({
  key: Buffer.concat([Buffer.from('302e020100300506032b657004220420', 'hex'), seed]),
  format: 'der', type: 'pkcs8',
});
const publicKey = createPublicKey(privateKey);
const rawPublic = publicKey.export({ format: 'der', type: 'spki' }).subarray(-32);
const masterDer = Buffer.concat([
  Buffer.from('3053020101300506032b657004220420', 'hex'), seed,
  Buffer.from('a123032100', 'hex'), rawPublic,
]);
const publicPem = publicKey.export({ format: 'pem', type: 'spki' });
const write = (name, bytes) => fs.writeFileSync(path.join(directory, name), bytes, { mode: 0o600, flag: 'wx' });
write('master-signing.pkcs8.b64', masterDer.toString('base64') + '\n');
write('release-signing.pkcs8.pem', privateKey.export({ format: 'pem', type: 'pkcs8' }));
write('deployment-public.pem', publicPem);
write('deployment-public.sha256', createHash('sha256').update(publicPem).digest('hex') + '\n');
console.log('Created the private key set and public-key fingerprint in', directory);
NODE
```

Set `WORKER_SIGNING_PRIVATE_KEY` to the contents of `master-signing.pkcs8.b64` through your secret manager. The release workflow's `RELEASE_ED25519_PRIVATE_KEY` uses the matching `release-signing.pkcs8.pem`. Distribute only `deployment-public.pem` and its trusted fingerprint to workers. On Windows, apply equivalent account-only ACLs; the sample's Unix modes are not a Windows ACL policy. Back up the private key set securely before use and plan any fleet-wide trust-key rotation deliberately.

`MODEL_REPO_BASE_URL` approves an HTTPS artifact prefix on the master. Each worker must independently approve it in `lifecycle.repository_bases`. `WORKER_RELEASE_BASE_URL` selects an immutable direct-HTTPS Windows release directory containing `release.json`, `release.json.sig`, and `9r-windows-x64.exe`. Redirecting GitHub download links and arbitrary install-script URLs do not satisfy that release contract. See [Windows trust and updates](../deploy/windows/README.md).

## Media and Telegram

| Feature | Master settings | Next step |
| --- | --- | --- |
| Private image/video/speech delivery | `MEDIA_STORAGE_BACKEND=s3` or `r2`, `MEDIA_S3_ENDPOINT`, `MEDIA_S3_BUCKET`, `MEDIA_S3_REGION`, `MEDIA_S3_ACCESS_KEY_ID`, `MEDIA_S3_SECRET_ACCESS_KEY` | Configure a private bucket and verify an actual upload/delivery; see [media storage](../deploy/worker-media.md#master-storage-configuration). |
| Telegram administration | `TELEGRAM_BOT_TOKEN`, `TELEGRAM_WEBHOOK_SECRET`, `TELEGRAM_WEBHOOK_URL` | Restart the master, bind allowed numeric IDs, and register the webhook from [Security](access-and-telegram.md#set-up-telegram). |
| Additional Telegram restriction | `TELEGRAM_ADMIN_IDS`, `TELEGRAM_ALLOWED_USER_IDS` | Optional restrictions intersect the persisted dashboard bindings; they do not create bindings. |

R2 here is object storage accessed from Rust, not a Cloudflare Workers control plane. Cloudinary and arbitrary media backends are not implemented. Object-storage root credentials and bot tokens stay on the master; the browser and worker receive only the scoped capabilities they need.

## Worker-local configuration

`9r worker init` creates `<root>/config/worker.json` and a protected enrollment credential. Choose the root/drive before enrollment. Stop the task/service before editing JSON and merge fields into that existing file.

| Field or file | Purpose | Guide |
| --- | --- | --- |
| `worker_id`, `control_url`, `root` | Enrollment identity and outbound `wss://HOST/ws/v1/workers` endpoint | [Windows](workers/windows.md), [Linux](workers/linux.md) |
| `runtime_templates` | Locally approved ports and context limit | [llama.cpp](workers/llama-cpp.md#2-configure-the-approved-executable) |
| `llama` | Executable pin, runtime version, optional local GGUF identities | [llama.cpp](workers/llama-cpp.md) |
| `comfyui` | Complete runtime inventory, search-path pin, approved workflows | [ComfyUI](workers/comfyui.md) |
| `openai_compatible` | Exact API identities/capabilities, credential paths, optional startup owner | [Integrations](integrations.md) |
| `command_profiles` | Explicit fixed/argument/shell execution policy; empty by default | [Commands](integrations.md#approve-a-command-on-each-machine) |
| `lifecycle` | Artifact sources, download/storage limits, approved storage aliases | [Models](models.md#configure-custom-storage-once-per-worker) |
| `lan_sync` | Private bind/advertised address and local TLS identity paths | [LAN sync](models.md#sync-verified-files-over-lan) |
| `config/worker.token` | Protected enrollment/reconnect credential; never hand-edit or share | [Worker runtime](../deploy/worker-runtime.md) |

`FOREST_CONTROL_URL` in the worker service environment overrides the JSON control URL on startup or signed subsystem reload. It must pass the same strict WSS validation. A master URL change also requires valid public TLS, current origin settings, and separate Telegram webhook registration if that public URL changed.

Changes to signed endpoint semantics require a new digest and registered version. Changing the JSON alone cannot make an old manifest approve a new command, model, path, or endpoint.
