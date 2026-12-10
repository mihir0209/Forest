# Cluster authentication, policy and Telegram integration

For human setup, use [accounts/MFA/Telegram](../docs/access-and-telegram.md) and [master/worker configuration](../docs/configuration.md). This page is the detailed API and security contract.

For master hosting, see [Deploy the Forest master](master-deployment.md).

These interfaces apply when the Rust master uses PostgreSQL. SQLite/legacy
gateway mode keeps its existing authentication behavior. The Rust master is the
authority; the dashboard must query it instead of deriving roles or MFA from a
JWT payload, email, display name, Telegram username or local settings.

## Deployment configuration

| Setting | Purpose |
| --- | --- |
| `DATABASE_URL` | Master PostgreSQL connection. Gateway and cluster migrations are additive and have separate version markers; use the current binary to apply them. |
| `JWT_SECRET` | Stable, high-entropy server signing key; changing it invalidates signed sessions. |
| `INITIAL_PASSWORD` | Explicit bootstrap credential, at least 12 bytes and not a placeholder. An existing secured stored dashboard credential takes precedence. The default `123456` never grants cluster access. |
| `ADMIN_API_TOKEN` | Explicit automation bootstrap token, resolved as persisted `admin:token`. It has no MFA assurance and cannot execute lifecycle mutations. |
| `FOREST_AUTH_MODE` | Exactly `mfa` (default when absent) or `password` (explicit login-only sensitive-action assurance). Other values reject startup. |
| `FOREST_MFA_KEY_B64` | Base64 encoding of exactly 32 random bytes. AES-256-GCM encrypts TOTP secrets with the user ID as associated data. Preserve this key securely; changing it makes enrolled secrets unreadable. |
| `ALLOWED_ORIGINS` | Comma-separated exact canonical origins, for example `https://forest.example.test,http://localhost:20128`. Wildcards, trailing slash variants, credentials and opaque origins do not match. When absent, only the request's same origin is permitted. |
| `AUTH_COOKIE_SECURE=true` | Keep the secure-cookie default enabled. Session cookies are secure unless `AUTH_COOKIE_INSECURE_LOCAL_DEV=true` is explicitly set with `NODE_ENV=development`. |
| `WORKER_SIGNING_PRIVATE_KEY` | Existing Task5 Ed25519 signing configuration. Required for lifecycle confirmations and operations. |
| `TELEGRAM_WEBHOOK_SECRET` | 1–256 ASCII letters, digits, `_` or `-`; compared in constant time with `X-Telegram-Bot-Api-Secret-Token`. |
| `TELEGRAM_BOT_TOKEN` | Optional Bot API token. When present, the outbox dispatcher uses only `https://api.telegram.org/bot<TOKEN>/<method>`. When absent or empty, delivery stays disabled. The token is read only by the server-side dispatcher and is never returned or stored in logs/outbox errors. |
| `TELEGRAM_ADMIN_IDS` | Optional comma-separated numeric restriction from the project specification. Every provided list is intersected with the active persisted database allowlist. |
| `TELEGRAM_ALLOWED_USER_IDS` | Backward-compatible optional comma-separated numeric restriction, intersected with `TELEGRAM_ADMIN_IDS` when both are set and always with persisted user/role binding. |
| `FOREST_TELEGRAM_TEST_URL` | Optional explicit **HTTP loopback fixture** endpoint, for development/test transport injection. It takes precedence over the production token transport. |

The production transport is present but disabled unless `TELEGRAM_BOT_TOKEN` is
configured. Do not set or use a real token in local tests. The integration suite
exercises only an injected loopback fixture; it does not prove provider delivery.

## Login and browser session contract

`POST /api/cluster/auth/login` accepts:

```json
{"email":"user@example.test","password":"a-long-temporary-test-credential"}
```

`POST /api/auth/login` preserves bootstrap login with
`{"password":"configured-bootstrap-credential"}`. Both now issue a persisted
48-hour cluster session, set `auth_token` as an HttpOnly `SameSite=Strict` cookie,
and return:

```json
{"token":"signed-session","csrf_token":"opaque-csrf","expires_in":172800,"user_id":"user:opaque-id"}
```

Bootstrap login additionally returns `success:true` and
`mustChangePassword:false`; its user is `admin:dashboard`. Bootstrap login can
enroll MFA and its persisted session can be revoked like any other user session.

`GET /api/cluster/auth/session` and the bridged `GET /api/auth/status` return:

```json
{"authenticated":true,"requireLogin":true,"authMode":"cluster","id":"user:opaque-id","role":"admin","security_mode":"mfa","mfa_required":true,"sensitive_actions_allowed":true,"sensitive_actions_expires_at":"2026-12-06T12:00:00Z","mfa_enabled":true,"mfa_pending":false,"mfa_fresh":true,"mfa_verified_at":"2026-12-04T12:00:00Z","mfa_expires_at":"2026-12-06T12:00:00Z","mfa_ttl_seconds":172800,"session_expires_at":"2026-12-06T12:00:00Z","csrf_token":"opaque-csrf"}
```

Real MFA time and expiry are `null` before verification. `mfa_enabled`, `mfa_pending`, `mfa_fresh`, `mfa_verified_at` and `mfa_expires_at` describe actual enrollment/verification in both modes. `security_mode` and `mfa_required` describe policy. `sensitive_actions_allowed` and `sensitive_actions_expires_at` describe effective session assurance, independent of role: consumers must separately retain endpoint RBAC and fail closed on missing, invalid or expired allowance. In password mode an active persisted session supplies that allowance until session expiry without fabricating MFA; in default MFA mode it additionally needs current actual MFA. Static API tokens have no persisted session and cannot gain this allowance. DB expiry, JWT expiry and cookie Max-Age use the same 48-hour session lifetime. MFA assurance lasts up to 48 hours from verification, capped by that session expiry; the API returns the actual expiry and policy TTL. Expired, revoked, disabled or unbound
sessions return 401. Status has `Cache-Control: no-store`; it recovers the current
session's CSRF value after a page reload. Every request resolves current role,
status, expiry and revocation from PostgreSQL. API-token sessions have no browser
CSRF value. User, operator and admin session JWTs are deliberately a separate
class (`forestSession:true`, `authenticated:false`) from legacy privileged
dashboard JWTs. Generic legacy/SSO JWTs cannot authenticate to the cluster.

For browser mutations, send the cookie with an exact permitted `Origin` and
`X-CSRF-Token` from login/session status. This includes job submit/cancel,
dashboard chat, image/video bridges, security/settings and lifecycle APIs.
Bearer-only machine requests need no CSRF token. If a request includes cookies,
the cookie mutation rules still apply even if it also includes Authorization.
SSE and other reads enforce the same origin policy. Credentialed CORS echoes
only an allowed exact origin, never `*`.

Login with an expired cookie is allowed to authenticate anew with a permitted
Origin and credentials, without the old session's CSRF token. Cookie login
without an Origin, or from an unapproved origin, fails. Do not infer an
authentication failure merely from `authenticated:false` inside the JWT: use the
status endpoint. Dashboard layout/login/header/guard code should use status for
cluster identity and should attach CSRF to every mutation to avoid login loops.

`DELETE /api/cluster/auth/session` or `POST /api/auth/logout` revokes the current
persisted session and clears its cookie; status then returns 401. Role, status,
credential, quota or OIDC-binding updates revoke all sessions for that user.

## Users, roles and quotas

Only persisted active admins can call:

* `GET /api/admin/users` → `{"users":[user,...]}`.
* `POST /api/admin/users` → 201 and the new user.
* `GET /api/admin/users/{id}` → user.
* `PATCH /api/admin/users/{id}` → updated user and session revocation.
* `DELETE /api/admin/users/{id}` → soft-disable user and revoke sessions.

Creation accepts email, credential (12–72 bytes), `role` (default `user`), optional
display name, quota object and optional authorized OIDC identity. Example:

```json
{"email":"operator@example.test","password":"a-long-temporary-test-credential","role":"operator","display_name":"Operator","quotas":{"rpm":60,"tpm":120000,"daily_jobs":500,"max_concurrent":2,"daily_media_bytes":1073741824,"max_context_tokens":32768,"max_output_tokens":4096},"oidc_identity":{"issuer":"https://issuer.example.test","subject":"verified-provider-subject"}}
```

PATCH accepts only `role`, `status` (`active`, `disabled`, `pending`),
`password`, `display_name`, `quotas`, `oidc_identity`. A null OIDC identity
removes the binding. The administrator must explicitly authorize the exact
verified issuer/subject pair; shared subject IDs at another issuer, arbitrary
email/name matches and generic SSO tokens never bind. Existing OIDC
`GET /api/auth/oidc/start` and callback retain provider signature/audience/nonce
verification; a bound active user receives the restricted cookie and redirects
to `/dashboard`. Session status then supplies role and CSRF. Unbound users get
401. Cluster SAML currently fails closed pending an equivalent trusted identity
binding; noncluster SAML is unchanged.

A user response contains only `id`, `email`, `display_name`, `status`,
`mfa_enabled`, `quotas`, `roles`. Credential hashes and encrypted TOTP material
are never returned. Admins can read all jobs/media; other users can read/cancel
only their own. Operators can read worker/model/deployment fleet information,
but cannot manage users, settings, credentials, manifests or lifecycle actions.

Quota values must be bounded nonnegative integers; unknown names fail closed:

| Name | Default | Maximum |
| --- | ---: | ---: |
| `rpm` | 600 | 100000 |
| `tpm` | 1000000 | 1000000000 |
| `daily_jobs` | 1000 | 100000 |
| `max_concurrent` | 4 | 100 |
| `daily_media_bytes` | 1073741824 | 1099511627776 |
| `max_context_tokens` | 131072 | 1048576 |
| `max_output_tokens` | 32768 | 1048576 |

Admission locks the existing user row. RPM/TPM reservations, daily counts and
concurrency share the accepted-job transaction across master instances. TPM and
context are conservative UTF-8 serialized input byte reservations, plus requested
maximum output for TPM, rather than a model-specific tokenizer/billing count.
Text output defaults to 2048 if omitted. A zero relevant cap disables admission.
Existing Task6 confirmed media bytes plus live reservations remain the media
authority; retries and expired grants do not create an independent quota count.

## MFA and lifecycle confirmation

Every MFA management endpoint requires the account's current persisted session, permitted browser Origin and CSRF. All account roles can manage their own entries. Successful responses use `Cache-Control: no-store`. Secrets are AES-256-GCM encrypted with user-ID associated data. The schema migrates legacy active and pending secrets independently once, preserving the active replay history, and clears legacy secret fields. Replaying migration never resurrects a removed entry.

- `GET /api/cluster/auth/mfa/authenticators` returns `{authenticators: [...], max_authenticators: 10}`. Each entry exposes only `id`, `name`, `state`, `created_at`, `confirmed_at`, and `last_used_at`. There is no secret, URI, ciphertext or replay counter in metadata.
- `POST /api/cluster/auth/mfa/enroll` with `{"name":"Personal phone"}` creates a separate pending entry and returns `authenticator_id`, `name`, `state`, `created_at`, `secret`, `otpauth_uri`, `algorithm: "SHA1"`, `digits: 6`, and `period: 30`. `{}` uses the name `Authenticator`. Names are trimmed, 1–64 Unicode characters, without control characters. The ten-entry cap includes pending entries and is enforced transactionally.
- `POST /api/cluster/auth/mfa/confirm` requires `{"authenticator_id":"pending-id","code":"123456"}`. Only that owned pending entry's code can confirm it. Activation preserves every other entry, clears actual MFA verification on all sessions, and verifies the current confirming session.
- `POST /api/cluster/auth/mfa/verify` with `{"code":"123456","authenticator_id":"active-id"}` verifies that active entry. Omit the ID to check the bounded active set. This does not confirm an unrelated pending entry. Confirmation and verification return `verified`, the matched `authenticator_id`, `confirmed`, actual RFC3339 `expires_at`, and remaining `expires_in`; verification is valid up to 172800 seconds, capped by session expiry.
- `DELETE /api/cluster/auth/mfa/authenticators/{id}` removes only that owned entry. The response exposes `removed`, `authenticator_id`, `mfa_enabled`, `assurance_invalidated`, and `sessions_revoked`. Removing pending entries preserves assurance. Removing any active entry invalidates real MFA on all sessions; removing the final active entry revokes all sessions. Unrelated pending entries remain. Redirect to login only when `sessions_revoked` is true.
- `POST /api/cluster/auth/mfa/disable` with `{}` deletes all pending and active entries, clears legacy remnants, and revokes all sessions; response `{disabled: true, sessions_revoked: true}` requires re-login. Local `9r admin recover-mfa` similarly removes every entry under existing local database/admin authority.

In default `mfa` mode, first enrollment and confirmation remain available before verification. Once any active entry exists, adding, confirming, removing or disabling entries requires current actual MFA assurance. In explicit `password` mode, the current persisted session suffices. Verification remains available and truthful in either mode. Keep creation secrets/URIs only in component memory until dismissed or confirmed; do not use logs, browser storage, secret-bearing hyperlinks or remote QR services. A pending entry can be confirmed after reload using its saved secret and stable ID.

TOTP uses RFC6238 SHA1, 30-second timesteps and a one-step drift window. Every authenticator has an independent durable consumed-counter high-water mark. A used code cannot be replayed for that entry across sessions/restarts. Five failed attempts per 30-second account window are shared across all entries and confirmation/verification paths.

Every lifecycle mutation except GET_STATUS requires a persisted active admin, an unrevoked unexpired session meeting the configured policy, and a two-minute single-use confirmation bound to user, session and exact request. `mfa` requires an active authenticator and real verification at or before the current time, within 48 hours and session expiry. `password` uses the current persisted session. Role checks, signing, worker authorization and confirmations apply in both. Static automation tokens cannot acquire session assurance. The service repeats these checks independently of HTTP.

Obtain `POST /v1/admin/operations/confirm` with the exact request, e.g. `{"action":"DRAIN","workers":["PC01"]}`, then send the same request plus returned `confirmation` to `POST /v1/admin/deployments`. The existing per-worker `POST /v1/admin/workers/{id}/operations` uses the same service. Controls use `POST /v1/admin/deployments/{id}/{cancel|resume}/confirm`, then the corresponding control endpoint with that confirmation.

`POST /api/version/update` also requires an active persisted admin session meeting the configured policy in PostgreSQL mode. Generic legacy/SSO JWTs, revoked/demoted users and automation tokens without a persisted user session cannot pass. Send the current cookie, approved Origin and CSRF; authentication failure returns 401 and missing/stale assurance returns 403. This endpoint has no separate confirmation endpoint. The existing production-build check applies after authorization. Noncluster update authentication is unchanged.

## Telegram and audit/outbox behavior

Admin links a numeric ID using `POST /api/cluster/auth/telegram/link` with
`{"user_id":"user:opaque-id","telegram_user_id":1234}`. Relinking clears prior session authorization. After satisfying the configured mode policy, that linked admin calls `POST /api/cluster/auth/telegram/authorize` with `{"telegram_user_id":1234}`. The returned expiry is the effective session allowance: real MFA expiry in `mfa` mode, session expiry in `password` mode. Authorization links the current session and never extends it. Operators may read allowed commands but cannot authorize or perform mutations.

Telegram status exposes the same `security_mode`, `mfa_required`, `sensitive_actions_allowed` and `sensitive_actions_expires_at`, alongside actual `mfa_fresh` and `mfa_expires_at`. Each binding has its own effective allowance and expiry; legacy `authorized_until_epoch` matches that expiry in epoch seconds. Binding allowance also requires an active env-allowed numeric ID and current linked admin session/account. It is false for operator/read-only bindings.

`POST /telegram/webhook` accepts ordinary Telegram Update JSON and the webhook
secret header. The numeric sender and private-chat ID must match, the account
must be an active linked admin/operator, and any environment allowlist further
restricts access. Supported reads: `/status`, `/nodes`, `/node <worker-id>`, `/models`,
`/jobs`. Supported mutations: `/deploy <worker-id>|all model version`,
`/switch <worker-id>|all model version`, `/delete <worker-id>|all model version`,
`/drain <worker-id>|all`, `/resume <worker-id>|all`, `/restart <worker-id>|all`.
Worker IDs use 1–64 ASCII letters, digits, underscores or hyphens and begin
with a letter or digit; existing PC01–PC14 IDs remain valid.

Mutations require the linked current admin session meeting the configured policy and issue an inline confirmation
with a compact opaque `f:` nonce (50 bytes total), not action/signature data.
Callbacks recheck actor, private chat, session, action, expiry and consumption.
Inline, absent and inaccessible callback-message forms are denied. Exact update
IDs are durable; unseen lower IDs are valid, payload collisions fail, and pending
admission is recovered by scheduler ticks. Source-key idempotence handles a crash
after deployment commit but before callback completion without duplicating the
deployment. Callback acknowledgement uses `answerCallbackQuery` in the outbox.

HTTP mutations get admitted audit rows before effects and finalized outcomes
(`success`, `denied`, `failure`), with `X-Correlation-Id`. Service-level events
also record persisted actor, target, action, outcome and correlation. Admin audit
read: `GET /api/cluster/admin/audit` or `/api/admin/audit` → `{"events":[...]}`.
No credentials, TOTP codes, enrollment secrets or raw worker errors enter these
security events or alert payloads.

Offline/stale workers, unhealthy runtime/GPU, low disk, failed/paused/expired
deployments and actual worker JOB_FAILED events enqueue sanitized deduplicated
alerts. Outbox dispatch claims rows with SKIP LOCKED, leases delivery, uses
exponential retry/backoff and stops after eight attempts. Delivery is at least
once; an HTTP success followed by a process crash can repeat a notification.
The scheduler supervises one independent delivery batch at a time, with a 25-second
batch deadline below its 30-second row lease; slow provider calls do not block
master renewal, reservation or heartbeats. Timed-out or failed batches recover
through the existing durable leases and retries. Each alert attempt intersects
current active persisted admin recipients with both configured numeric ID
restrictions. A restriction change applies to retries; malformed restrictive
configuration excludes every recipient.
The explicitly configured local fixture verifies `sendMessage` and
`answerCallbackQuery`; it is not proof of real Telegram delivery.

### Dashboard setup

An administrator can complete setup under **Security → Telegram administration**.
Keep `TELEGRAM_BOT_TOKEN` and `TELEGRAM_WEBHOOK_SECRET` in the master's private
environment file. Set `TELEGRAM_WEBHOOK_URL=https://<public-master>/telegram/webhook`
and restart the master. The dashboard shows configuration booleans, never tokens
or the webhook secret. It can check bot identity and webhook delivery health,
link the current account's numeric Telegram ID, authorize commands after satisfying the configured session policy, register the configured callback, and enqueue a private test notification.
Open the bot and send `/start` before testing notification delivery.

The setup API lives at `/api/cluster/admin/telegram` (GET), with POST actions
`/probe`, `/webhook`, and `/test`. All require a persisted admin session and the
normal CSRF/origin boundary. Registration, binding changes and test sends require the effective sensitive-action allowance: MFA verification in default `mfa` mode, current persisted login in explicit `password` mode.
Registration accepts only the callback from the master environment: public
HTTPS on port 443, exact `/telegram/webhook` path, no IP literals, credentials,
query, or fragment. It retains pending updates. Test sends target only an active
binding owned by the current administrator and allowed by both numeric-ID
restrictions. A queued notification is not a delivery receipt.

Bot API calls use the same fixed-origin transport, response bounds, deadlines,
and redirect refusal as alert delivery. Probe results project safe fields only;
upstream errors, raw webhook URLs, and credentials are not echoed. Setting
`FOREST_TELEGRAM_TEST_URL` explicitly switches both setup and outbox to the same
HTTP loopback fixture. The dashboard labels this mode; it does not count as a
live Telegram end-to-end test.
