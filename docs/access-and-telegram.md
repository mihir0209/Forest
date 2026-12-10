# Accounts, authenticator, and Telegram administration

Forest resolves access from persisted active users, roles and sessions in PostgreSQL. Open **Cluster → Security** for your current session and **Users** for account administration. Ordinary AI clients use provisioned API keys rather than dashboard cookies.

## Choose a role

| Role | Normal access |
| --- | --- |
| `user` | Submit jobs, read/cancel own jobs, retrieve own authorized media |
| `operator` | User access plus read fleet/model/deployment state and allowed Telegram reads |
| `admin` | Manage users, enrollment, settings, model registration, deployments, security and audit |

Sensitive lifecycle actions also require the administrator's fresh authenticator verification and exact operation confirmation. An administrator role or static `ADMIN_API_TOKEN` alone does not satisfy that assurance.

Bootstrap password login creates a persisted administrator session. After initial setup, create named accounts with unique credentials and appropriate quotas. Role/status/password/quota/identity changes revoke the affected account's sessions. Sign in again after such a change. The [security contract](../deploy/cluster-security.md#users-roles-and-quotas) lists quota fields and API limits.

## Enroll an authenticator for the first time

1. Sign in through the configured exact browser origin and open **Security**.
2. Select **Create authenticator enrollment**. Initial enrollment does not require an authenticator that does not yet exist.
3. Save the returned secret in your own RFC6238 TOTP app: SHA1, six digits, thirty-second period. Treat it like a password; it is shown only for enrollment.
4. Enter its current six-digit code and verify.
5. Verification is valid for up to 48 hours from verification, capped by this dashboard session’s expiry. The server returns the actual expiry. Perform the intended sensitive action while that window is valid.

Creating another pending enrollment replaces the previous pending secret; use the latest entry. A wrong-code error includes phone automatic date, time and time-zone guidance. Pending-secret replay history starts independently when it is first verified; replacement does not remove the active authenticator until that succeeds. A consumed code cannot be reused across sessions/restarts. Wait for the next thirty-second code when asked. Excess failed attempts are throttled. The master requires a correctly configured persistent `FOREST_MFA_KEY_B64` to store/decrypt secrets.

MFA protects worker execution and lifecycle authority, not inference performance. Before a destructive deployment, the dashboard also obtains a one-use confirmation bound to the exact request and current administrator session, expiring after two minutes. Editing the request invalidates that confirmation.

## Replace, disable, or recover

To replace an enabled authenticator, verify a fresh code from the current one first, then enroll/verify its replacement. The old authenticator remains active until successful replacement verification. To disable, verify first and use the disable action; all account sessions are then revoked and re-login is required.

If the authenticator is lost, an operator with **local master database authority** can deliberately reset an active administrator:

```sh
9r admin recover-mfa --user-id ACCOUNT_ID --confirm ACCOUNT_ID
```

Replace both occurrences with the same persisted account ID. Supply the master's actual PostgreSQL environment through its approved local administration procedure. This is a local recovery command, not a public HTTP bypass. It clears the authenticator, revokes all account sessions and related Telegram confirmation nonces, and records an audit event. Sign in and enroll your own authenticator again. Do not change the master encryption key as an account-recovery method.

## Set up Telegram

Use a bot you control and a stable public HTTPS master endpoint. Worker IP addresses are irrelevant to webhook delivery.

1. Put `TELEGRAM_BOT_TOKEN`, a random `TELEGRAM_WEBHOOK_SECRET`, and `TELEGRAM_WEBHOOK_URL=https://forest.example.com/telegram/webhook` in the master's private environment.
2. Restart the master with that environment. Setting variables alone does not register Telegram's webhook.
3. Open the bot in Telegram and send `/start` so it can send you private replies.
4. Verify admin MFA in the dashboard and open **Security → Telegram administration**.
5. Enter each permitted positive numeric Telegram user ID, choose its active Forest admin/operator account, and select **Allow Telegram ID**. Multiple people are supported; usernames and display names are not authorization identifiers.
6. Select **Check bot identity and registration** to inspect the bot and current webhook, then **Register webhook and command menu**. This registers the webhook and all 13 slash commands for private chats. If command-menu registration fails after webhook registration, retry the registration action.
7. Select your own active, allowed binding and **Send me a test message**. Check actual receipt in Telegram. A queued outbox row is not delivery proof.
8. Test `/status` or `/nodes`. For administrative commands, freshly verify MFA and select **Authorize my Telegram commands** for your own bound ID.

The webhook must use public HTTPS on port 443, a DNS hostname, and the exact `/telegram/webhook` path, without credentials, query or fragment. The dashboard registers only the environment-configured URL. It never accepts or reveals the bot token in the browser.

`TELEGRAM_ADMIN_IDS` and `TELEGRAM_ALLOWED_USER_IDS` are optional additional numeric restrictions. Every configured list intersects the active persisted dashboard bindings; an environment-only ID does not grant access. Leave both unset to manage the allowlist entirely in the dashboard. A malformed restrictive list denies access.

## Use commands and confirmations

| Command | Result |
| --- | --- |
| `/start`, `/help` | Main menu and command/access help |
| `/status` | Master readiness and counts of enrolled/online workers |
| `/nodes` or `/node WORKER` | Fleet or selected worker state |
| `/models` | Registered model information |
| `/jobs` | Recent allowed job information |
| `/drain WORKER`, `/resume WORKER`, `/restart WORKER` | Confirmed worker lifecycle operation |
| `/deploy WORKER MODEL VERSION`, `/switch WORKER MODEL VERSION`, `/delete WORKER MODEL VERSION` | Confirmed exact model operation |

Mutations can use `all` in the worker selector. They require a currently authorized **admin's own** fresh dashboard session and an inline one-use confirmation. Operators can use reads but cannot authorize lifecycle mutations. The numeric sender must match the private-chat ID; group/inaccessible/inline callback forms do not grant authority. Expired sessions, revoked bindings or stale MFA invalidate confirmations.

The menu has **Status**, **Workers**, **Models**, **Jobs**, and **Help / main menu** buttons. Worker, model, and job lists show four records per page, with **Previous**, **Next**, and **Refresh** as applicable. `/node WORKER` adds **Back to workers**. Jobs are limited to the latest 100 visible to the account. Read buttons query current records and send a new reply; they do not grant mutation authority.

For disconnected/offline workers, runtime health is **unavailable**. VRAM and disk figures are labeled **Last reported**, with the last heartbeat timestamp. These figures are not live measurements or proof that a runtime is unhealthy. Registered model rows describe the catalog, not inference readiness.

A mutation first shows its action, exact target worker IDs or `all enrolled workers`, and model/version where relevant. Select **Confirm** or **Cancel** within two minutes. Confirmation is single-use and remains bound to the sender, private chat, authorized session, and exact request. Cancel replies `Cancelled. No deployment was created by this cancellation. Send /help to open the menu.` It does not cancel an earlier deployment. An accepted confirmation replies `Operation accepted. Deployment: DEPLOYMENT_ID` and directs you to **Operations** at `/cluster/deployments`. Track that ID there; acceptance is not worker completion. An already-used confirmation instructs you to check Operations before submitting again. Expired authorization requires fresh dashboard MFA and **Authorize my Telegram commands**.

An artifact install still needs approved download source grants; `/deploy` cannot infer missing URLs from a model name. Use the dashboard deployment flow for those installs. Telegram is an operational interface, not an interactive arbitrary-shell editor or a replacement for local worker approvals. Replies show bounded human-readable operational fields, without raw manifests, prompts, or full request payloads. Some dashboard actions have no Telegram form.

The later [December 8 human UX acceptance](../deploy/human-ux-acceptance-2026-12-08.md) records live Bot API registration and exact readback of all 13 private-chat commands, a matching configured webhook, and zero pending updates. It also records actual browser navigation and confirms the temporary Windows group was deleted after its original TTL. Human Telegram button presses and perceived chat latency remain unverified. This source review does not add live delivery or human UX acceptance.

## Restore a changed public URL

If a temporary tunnel changes, update `TELEGRAM_WEBHOOK_URL`, restart the master, verify MFA and register the webhook again. Also update browser origins and any worker control URLs that used the old host. Check that the tunnel forwards the webhook secret header and reaches the same master. A tunnel supplies HTTPS reachability, not a separate control-plane deployment.

For a denied webhook, first inspect configuration booleans and bot/webhook health. Confirm the current secret header, active numeric binding, optional restrictions and private-chat sender. Audit rows such as `http.post /telegram/webhook denied` show a boundary refusal; they do not alone identify which value is wrong. Never paste the bot token, webhook secret, raw authorization headers, enrollment secret or MFA secret into a support message.

## Session and identity boundaries

Browser mutations require the current cookie, exact permitted `Origin`, and session CSRF token. Logging out revokes the persisted session. The UI recovers current role/MFA/CSRF from the server's session endpoint; a JWT's display fields are not independent authority. [Troubleshooting](troubleshooting.md#login-reports-origin-or-csrf-forbidden) covers localhost errors.

OIDC access requires an explicitly authorized issuer/subject binding and an active user. Arbitrary email/name matches are not sufficient. Cluster SAML remains unavailable pending equivalent trusted identity binding. See [the security reference](../deploy/cluster-security.md) for the complete session/audit/outbox contract.
