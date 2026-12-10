# Accounts, authenticators, and Telegram administration

Forest resolves access from persisted active users, roles and sessions in PostgreSQL. Open **Cluster → Security** for your current session and **Users** for account administration. Ordinary AI clients use provisioned API keys rather than dashboard cookies.

## Choose a role

| Role | Normal access |
| --- | --- |
| `user` | Submit jobs, read/cancel own jobs, retrieve own authorized media |
| `operator` | User access plus read fleet/model/deployment state and allowed Telegram reads |
| `admin` | Manage users, enrollment, settings, model registration, deployments, security and audit |

Sensitive actions always require an active persisted session and the endpoint's required role. In the default `FOREST_AUTH_MODE=mfa` mode, they also require current authenticator verification. Explicit `FOREST_AUTH_MODE=password` makes login sufficient for dashboard operations allowed by that role; authenticators remain optional. Static `ADMIN_API_TOKEN` access has no user session and gains no sensitive-action authority from either mode. Exact operation confirmation, signing, worker approvals, and browser Origin/CSRF still apply.

Bootstrap password login creates a persisted administrator session. After initial setup, create named accounts with unique credentials and appropriate quotas. Role/status/password/quota/identity changes revoke the affected account's sessions. Sign in again after such a change. The [security contract](../deploy/cluster-security.md#users-roles-and-quotas) lists quota fields and API limits. Users, operators and administrators can all manage authenticators for their own account.

## Enroll an authenticator for the first time

1. Sign in through the configured exact browser origin and open **Security**. The page shows the configured mode, effective sensitive-action expiry, and actual MFA status separately.
2. Enter an **Authenticator name** such as Personal phone and select **Create authenticator enrollment**. Initial enrollment is available before MFA verification.
3. Save the displayed secret privately in your RFC6238 TOTP app: SHA1, six digits, thirty-second period. The secret and provisioning URI appear only at creation as text. They are never stored in browser storage or exposed through a secret-bearing link.
4. In **Your authenticators**, find that named pending entry and select **Confirm NAME** with its current six-digit code. This confirms that specific entry and verifies the current session. Reloading preserves pending metadata and its confirmation form, so a saved secret can still be confirmed; the secret cannot be displayed again.
5. Dashboard sessions last 48 hours. Real MFA verification lasts up to 48 hours from verification, capped by session expiry. In password mode, the effective sensitive-action allowance instead lasts until session expiry even when MFA has never been verified. This allowance does not grant a role.

Up to ten separate active and pending entries can belong to the same Forest account. Each has its own secret and replay history; adding or confirming one preserves the others. In MFA mode, once any active entry exists, adding, confirming or removing another entry requires current verification. In password mode, the persisted session is sufficient. Use **Verify an active authenticator**, choose an entry or **Any active authenticator**, and enter its code; an active code does not confirm an unrelated pending entry.

A consumed code cannot be reused for the same authenticator across sessions/restarts. Wait for the next thirty-second code when asked. Excess failed attempts share one account-level throttle across every entry. If a current code does not match, check automatic phone date, time and time zone. The master requires a correctly configured persistent `FOREST_MFA_KEY_B64` to store/decrypt secrets.

Before a destructive deployment, the dashboard also obtains a one-use confirmation bound to the exact request and current administrator session, expiring after two minutes. Editing the request invalidates that confirmation. MFA does not affect inference performance.

## Replace, disable, or recover

To replace a device, add and confirm a separately named authenticator, then remove the old entry explicitly. Removing a pending entry preserves existing MFA verification. Removing any active entry clears real MFA verification across all sessions; removing the last active entry also revokes every account session, in either mode. Other pending entries remain. The dashboard redirects to login only when the removal response says sessions were revoked.

**Disable all authenticators** deletes every active and pending entry and revokes all account sessions. Sign in again afterward. MFA mode requires current verification for removal/disable when any active entry exists; pending-only first enrollment can be canceled without prior MFA. Password mode requires the current persisted session. MFA remains optional after signing in again in password mode.

If all authenticators are lost, an operator with **local master database authority** can deliberately reset an active administrator:

```sh
9r admin recover-mfa --user-id ACCOUNT_ID --confirm ACCOUNT_ID
```

Replace both occurrences with the same persisted account ID. Supply the master's actual PostgreSQL environment through its approved local administration procedure. This is a local recovery command. It clears every authenticator, revokes all account sessions and related Telegram confirmation nonces, and records an audit event. Sign in and enroll your own authenticator again. Do not change the master encryption key as an account-recovery method.

## Set up Telegram

Use a bot you control and a stable public HTTPS master endpoint. Worker IP addresses are irrelevant to webhook delivery.

1. Put `TELEGRAM_BOT_TOKEN`, a random `TELEGRAM_WEBHOOK_SECRET`, and `TELEGRAM_WEBHOOK_URL=https://forest.example.com/telegram/webhook` in the master's private environment.
2. Restart the master with that environment. Setting variables alone does not register Telegram's webhook.
3. Open the bot in Telegram and send `/start` so it can send you private replies.
4. Sign in as an administrator and open **Security → Telegram administration**. In MFA mode, enroll or verify an authenticator first; in password mode, login is sufficient.
5. Enter each permitted positive numeric Telegram user ID, choose its active Forest admin/operator account, and select **Allow Telegram ID**. Multiple people are supported; usernames and display names are not authorization identifiers.
6. Select **Check bot identity and registration** to inspect the bot and current webhook, then **Register webhook and command menu**. This registers the webhook and all 13 slash commands for private chats. If command-menu registration fails after webhook registration, retry the registration action.
7. Select your own active, allowed binding and **Send me a test message**. Check actual receipt in Telegram. A queued outbox row is not delivery proof.
8. Test `/status` or `/nodes`. For administrative commands, ensure the page shows a current sensitive-action allowance and select **Authorize my Telegram commands** for your own bound ID. Verify an authenticator first in MFA mode; password mode uses your current login.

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

Mutations can use `all` in the worker selector. They require a currently authorized **admin's own** dashboard session meeting the configured mode policy and an inline one-use confirmation. Operators can use reads but cannot authorize lifecycle mutations. The numeric sender must match the private-chat ID; group/inaccessible/inline callback forms do not grant authority. Expired/revoked sessions, revoked bindings and, in MFA mode, missing or expired MFA invalidate confirmations. Password mode still requires the linked current administrator session; an allowed numeric ID alone cannot authorize commands.

The menu has **Status**, **Workers**, **Models**, **Jobs**, and **Help / main menu** buttons. Worker, model, and job lists show four records per page, with **Previous**, **Next**, and **Refresh** as applicable. `/node WORKER` adds **Back to workers**. Jobs are limited to the latest 100 visible to the account. Read buttons query current records and send a new reply; they do not grant mutation authority.

For disconnected/offline workers, runtime health is **unavailable**. VRAM and disk figures are labeled **Last reported**, with the last heartbeat timestamp. These figures are not live measurements or proof that a runtime is unhealthy. Registered model rows describe the catalog, not inference readiness.

A mutation first shows its action, exact target worker IDs or `all enrolled workers`, and model/version where relevant. Select **Confirm** or **Cancel** within two minutes. Confirmation is single-use and remains bound to the sender, private chat, authorized session, and exact request. Cancel replies `Cancelled. No deployment was created by this cancellation. Send /help to open the menu.` It does not cancel an earlier deployment. An accepted confirmation replies `Operation accepted. Deployment: DEPLOYMENT_ID` and directs you to **Operations** at `/cluster/deployments`. Track that ID there; acceptance is not worker completion. An already-used confirmation instructs you to check Operations before submitting again. Expired authorization requires a current dashboard session, authenticator verification in MFA mode, and **Authorize my Telegram commands** again. Each binding shows its own effective command-authorization expiry.

An artifact install still needs approved download source grants; `/deploy` cannot infer missing URLs from a model name. Use the dashboard deployment flow for those installs. Telegram is an operational interface, not an interactive arbitrary-shell editor or a replacement for local worker approvals. Replies show bounded human-readable operational fields, without raw manifests, prompts, or full request payloads. Some dashboard actions have no Telegram form.

The later [December 8 human UX acceptance](../deploy/human-ux-acceptance-2026-12-08.md) records live Bot API registration and exact readback of all 13 private-chat commands, a matching configured webhook, and zero pending updates. It also records actual browser navigation and confirms the temporary Windows group was deleted after its original TTL. Human Telegram button presses and perceived chat latency remain unverified. This source review does not add live delivery or human UX acceptance.

## Restore a changed public URL

If a temporary tunnel changes, update `TELEGRAM_WEBHOOK_URL`, restart the master, satisfy the configured session policy and register the webhook again. Also update browser origins and any worker control URLs that used the old host. Check that the tunnel forwards the webhook secret header and reaches the same master. A tunnel supplies HTTPS reachability, not a separate control-plane deployment.

For a denied webhook, first inspect configuration booleans and bot/webhook health. Confirm the current secret header, active numeric binding, optional restrictions and private-chat sender. Audit rows such as `http.post /telegram/webhook denied` show a boundary refusal; they do not alone identify which value is wrong. Never paste the bot token, webhook secret, raw authorization headers, enrollment secret or MFA secret into a support message.

## Session and identity boundaries

Browser mutations require the current cookie, exact permitted `Origin`, and session CSRF token. Logging out revokes the persisted session. The UI recovers current role/MFA/CSRF from the server's session endpoint; a JWT's display fields are not independent authority. [Troubleshooting](troubleshooting.md#login-reports-origin-or-csrf-forbidden) covers localhost errors.

OIDC access requires an explicitly authorized issuer/subject binding and an active user. Arbitrary email/name matches are not sufficient. Cluster SAML remains unavailable pending equivalent trusted identity binding. See [the security reference](../deploy/cluster-security.md) for the complete session/audit/outbox contract.
