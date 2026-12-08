# Real master and frontend acceptance

The local launcher runs the actual Rust `9r serve`, embedded Next.js dashboard,
and persistent PostgreSQL. It does not seed workers, models, jobs, telemetry,
or inference responses. Empty pages reflect missing real configuration.

From `/devspace/Projects/Forest`:

```sh
node scripts/cluster-preview.mjs start
node scripts/cluster-preview.mjs credentials
```

The retained filename is for compatibility. The runtime receipt says
`mode: real-master`. Open either `http://localhost:20127/login` or
`http://127.0.0.1:20127/login`. Retrieve your local login only in your terminal;
leave email blank for the initial administrator. Administrators land on the
normal 9Router dashboard. **Cluster** appears in its sidebar. Operators and
ordinary users retain their role-specific surfaces.

The private environment is
`/home/ghostrider/.local/state/forest-preview/master.env`. Root `.env.example`
documents production settings. Both exact local origins must be listed in
`ALLOWED_ORIGINS`; include the port. Public deployment requires secure cookies
and its exact HTTPS origin. Restart after changing environment values.

## Try the operational controls

1. Open **Cluster > Fleet** to inspect actual enrolled machines and heartbeats.
   **Add a worker** issues a one-use enrollment token, valid for 15 minutes.
   Configure the machine with the native `9r worker` and approved runtime or
   endpoint, install its pinned public key, and enable its startup service.
2. Open a worker. **Drain**, **Resume**, **Restart**, **Update**, and **Get status**
   select its exact target in the deployment wizard. Mutations require fresh
   MFA plus review. Update requires a signed release directory configured by
   `WORKER_RELEASE_BASE_URL`; an arbitrary install script is not executed.
3. Open **Chat**, select an actual signed model, and submit a short request.
   **Jobs** shows its real worker attempt, timing, output, and cancellation.
   Windows trials without GPUs test approved remote endpoints. Local GGUF
   offload requires real GPU hardware and approved llama.cpp artifacts.
4. **Models** accepts complete actual signed manifests. The form has no fake
   file sizes, checksums, or model responses.
5. **Users** manages real accounts, roles, and quota overrides. Elevated
   changes require fresh MFA.

## Connect the Telegram bot

Configure privately, then restart the master:

```dotenv
TELEGRAM_BOT_TOKEN=
TELEGRAM_WEBHOOK_SECRET=
TELEGRAM_WEBHOOK_URL=https://your-public-master/telegram/webhook
TELEGRAM_ADMIN_IDS=
TELEGRAM_ALLOWED_USER_IDS=
```

The callback must reach this same Rust master over public HTTPS on port 443.
A loopback URL cannot receive Telegram updates. Keep the token out of chat and
Git. The secret accepts letters, digits, underscore, and hyphen (1–256 chars).
Empty env ID lists leave access entirely to the dashboard; configured lists
further restrict it. Setting env values alone does not register the webhook.

1. In **Cluster > Security**, verify your authenticator code.
2. Under **Telegram administration**, select **Check bot identity and registration** and inspect the username.
3. Add each person's numeric Telegram ID and select their active admin/operator
   account, then select **Allow Telegram ID**. Revoke access here when needed; authorization and pending command
   confirmations are invalidated too. Ownership cannot be silently reassigned.
4. Each allowed person opens the bot's private chat and sends `/start`.
5. Select **Register webhook and command menu** to provision the webhook and all 13 private-chat slash commands. Select **Send me a test message** for your own active ID.
   Confirm actual receipt; an outbox queue acknowledgement is not delivery.
6. Send `/status`, `/nodes`, `/models`, and `/jobs`. Mutating commands require
   that person's own freshly verified session and a two-minute single-use
   confirmation. Adding another person never lends them the admin's session.

For paginated menus, offline telemetry, exact confirmation/cancel replies, and operation receipt tracking, use the current [Telegram operator guide](../docs/access-and-telegram.md#use-commands-and-confirmations). A real human bot conversation remains outside the [December 8 storage acceptance](stored-models-acceptance-2026-12-08.md#remaining-limits).

## Verification and lifecycle

```sh
NODE_OPTIONS=--max-old-space-size=2048 ./build.sh --rebuild-ui
cargo test --locked --manifest-path rust/app/Cargo.toml -- --test-threads=1
node scripts/cluster-preview.mjs status
node scripts/cluster-preview.mjs stop
```

Set `TEST_DATABASE_URL` to a disposable PostgreSQL database for integration
tests. They use isolated schemas. Serial test execution avoids process-global
environment interference. Use bare Cargo and honor the host build queue.
Stopping the local master retains its private environment, user accounts, MFA,
and database volume. The Azure trial has a separate fixed deletion timer.
