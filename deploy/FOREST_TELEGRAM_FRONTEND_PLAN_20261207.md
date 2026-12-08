# Telegram setup and local frontend acceptance

Spec: `FOREST_CLUSTER_SPEC.md`, Telegram security contract in `deploy/cluster-security.md`.

## Global Constraints

- Keep the master, webhook, and embedded UI inside the Rust `9r` deployment. Preserve existing gateway and worker behavior.
- Preserve all pre-existing dirty and staged changes. Work in the user-requested `/devspace/Projects/Forest` branch. No Azure resources or paid inference requests in this scope.
- Bot tokens and webhook secrets live only in master environment configuration, never browser forms, responses, audit details, or logs. Bot API calls use fixed HTTPS `api.telegram.org`, no redirects, bounded responses and deadlines. Test override is HTTP loopback only.
- Persisted admin sessions, CSRF/origin checks, audit, current-account bindings, and fresh MFA gate privileged Telegram actions. Fail closed for other accounts, disabled users, invalid URLs, malformed upstream results, and disallowed Telegram IDs.
- Run bare sequential `cargo` with `--locked`. Never set RUSTFLAGS or bypass the host memory coordinator. Do not build Rust and Next.js concurrently.
- Read installed Next.js guidance before edits. Browser acceptance uses actual compiled embedded Rust UI and disposable loopback PostgreSQL; local fixtures must be reported as fixtures.
- Live Telegram testing requires the user's bot token and explicit configured public HTTPS callback. Do all independent work first; request missing private configuration only after a reviewable local result exists.

## Task 1: Secure Telegram setup API

Add a small `cluster/telegram_setup.rs` module and routes, reusing existing `security_api`, `telegram`, and alert outbox machinery. New interface:

- `GET /api/cluster/admin/telegram`: persisted admin only; return environment configuration booleans, safe configured webhook URL, linked IDs owned by current account, allowlist and authorization status, and setup guidance. Do not perform external API calls on this GET.
- `POST /api/cluster/admin/telegram/probe`: persisted admin; call `getMe` and `getWebhookInfo`, return only safe bot identity and webhook status fields. Malformed responses fail safely and no token can appear in errors.
- `POST /api/cluster/admin/telegram/webhook`: persisted admin with fresh MFA; register only `TELEGRAM_WEBHOOK_URL` from master env, require valid public HTTPS without credentials/query/fragment and exact `/telegram/webhook` path, valid `TELEGRAM_WEBHOOK_SECRET`, and configured bot transport. Use `setWebhook` with `secret_token`, `allowed_updates=["message","callback_query"]`, `drop_pending_updates=false`. Audit registration. Never accept arbitrary URL from browser.
- `POST /api/cluster/admin/telegram/test`: persisted admin with fresh MFA; only target a positive numeric `telegram_user_id` actively linked to the same account and permitted by existing allowlists. Enqueue a fixed plain-text test through existing durable outbox; return queued status and outbox identity, not a delivery claim. Audit enqueue.

Use `FOREST_TELEGRAM_TEST_URL` for loopback API fixtures consistently with existing alerts transport; keep production transport fixed. Reuse helpers rather than duplicating transport validation where practical. Existing link/authorize routes remain available; new UI links only its own account. Ensure status reflects actual remaining authorization lifetime. Add focused backend tests including auth/RBAC, fresh-MFA, ID ownership/allowlist, invalid webhook, sanitized upstream failures and registration payload. Document `TELEGRAM_WEBHOOK_URL` in root `.env.example` and setup docs.

## Task 2: Telegram security-page setup UI

Read Task 1 report for final API details. Add an admin-only Telegram section to existing Security page using its existing components. Show configuration checklist, safe bot identity/probe results and webhook health, link numeric Telegram ID to current account, authorize the linked ID using current fresh MFA, register webhook, and queue a test message. Show useful pending/error/success states and explain opening the bot and sending `/start` first. Keep token out of UI. Explain fresh-MFA window and two-minute single-use destructive confirmations. Provide clear local-testing limitation for public HTTPS webhook. Do not redesign unrelated screens. Implement desktop and narrow-width usable layout, accessible labels.

## Task 3: Executable acceptance and user runtime

Fix `scripts/verify-cluster-browser.mjs` by enrolling/verifying MFA before privileged role creation; test missing-MFA deployment denial by explicitly expiring assurance, then reverify using a new nonreplayed TOTP counter. Extend actual-browser acceptance to the Telegram setup UI backed by a local Bot API HTTP fixture, with durable delivery and explicit negative RBAC/CSRF/ownership checks. Use local fixture inference only; no paid provider/video request. Preserve existing acceptance coverage and improve deterministic waits if real defects appear.

Run focused Rust security/Telegram tests against disposable loopback PostgreSQL, full appropriate Rust tests if feasible, the prescribed `./build.sh --rebuild-ui`, and compiled-binary browser acceptance. Keep concrete logs/JSON/screenshots outside tracked product files. Review changes and results. Add a reproducible script and concise user acceptance guide, then start a private loopback master/PostgreSQL runtime on an available port with mode-0600 credentials outside the repo. Leave user test runtime running intentionally and report URL, how to retrieve credentials, sample actions, and stop command. No fake online production workers or inference readiness claims. Live Chrome/Telegram test proceeds only when private token/public callback are supplied; otherwise record precisely what remains.
