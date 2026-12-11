"use client";

import ClusterSelect from "./ClusterSelect";

import { useEffect, useState } from "react";
import { Button, Card, Input } from "@/shared/components";
import { formatDate, request, useResource, useSession } from "./client";
import { hasCurrentMfa, hasSensitiveActionAllowance, isPasswordMode, useSecurityTime } from "./securityPolicy";

const endpoint = "/api/cluster/admin/telegram";

export default function TelegramSetup() {
  const session = useSession();
  const resource = useResource(session.role === "admin" ? endpoint : null, 15000);
  const now = useSecurityTime();
  const [telegramId, setTelegramId] = useState("");
  const [accountId, setAccountId] = useState(session.id);
  const [probe, setProbe] = useState(null);
  const [busy, setBusy] = useState("");
  const [error, setError] = useState("");
  const [message, setMessage] = useState("");
  const data = resource.data;
  const passwordMode = isPasswordMode(session);
  const allowed = session.role === "admin" && hasSensitiveActionAllowance(session, now) && hasSensitiveActionAllowance(data, now) && !resource.error;
  useEffect(() => {
    if (!telegramId && data?.bindings?.some((binding) => binding.active && binding.own)) setTelegramId(String(data.bindings.find((binding) => binding.active && binding.own).telegram_user_id));
  }, [data, telegramId]);

  async function run(action, work) {
    if (busy || resource.error || (action !== "probe" && !allowed)) return;
    setBusy(action); setError(""); setMessage("");
    try { setMessage(await work()); resource.refresh(); }
    catch (failure) { setError(failure.message); }
    finally { setBusy(""); }
  }
  function numericId() {
    const value = Number(telegramId);
    if (!/^[1-9][0-9]*$/.test(telegramId) || !Number.isSafeInteger(value)) throw new Error("Enter your positive numeric Telegram user ID.");
    return value;
  }
  const linked = data?.bindings?.find((binding) => String(binding.telegram_user_id) === telegramId);
  const disabled = Boolean(busy) || Boolean(resource.error);
  if (session.role !== "admin") return null;

  return <section id="telegram" aria-labelledby="telegram-setup-title" className="space-y-4">
    <h2 id="telegram-setup-title" className="text-2xl font-semibold">Telegram administration</h2>
    <p className="text-sm text-text-muted">Allow specific people to use the bot by linking their numeric Telegram IDs to active administrator or operator accounts. Bot credentials stay in the master environment.</p>
    <Button type="button" variant="outline" disabled={Boolean(busy) || resource.loading} onClick={resource.refresh}>Refresh Telegram status</Button>
    <ol className="list-decimal pl-5 space-y-1 text-sm"><li>Configure the bot and a reachable public HTTPS callback, then check its registration.</li><li>{passwordMode ? "Use your signed-in administrator session" : "Verify an authenticator"} and link your numeric Telegram ID to your Forest account.</li><li>Open the bot in a private chat, send /start, then authorize commands and test delivery.</li></ol>
    {error && <p role="alert">{error}</p>}
    {message && <p role="status">{message}</p>}
    {resource.error && <p role="alert">{resource.error} <button onClick={resource.refresh}>Retry Telegram status</button></p>}
    {!data ? <p role="status">Loading Telegram configuration…</p> : <>
      <Card title="1. Configure the master">
        <ul className="list-disc pl-5 space-y-1 text-sm">
          <li>Bot token: {data.configured.bot_token ? "configured" : "missing — set TELEGRAM_BOT_TOKEN"}</li>
          <li>Bot transport: {data.configured.transport ? "configured" : "missing or invalid"}</li>
          <li>Webhook secret: {data.configured.webhook_secret ? "configured" : "missing or invalid — set TELEGRAM_WEBHOOK_SECRET"}</li>
          <li>Public HTTPS callback: {data.configured.webhook_url ? "configured" : "missing or invalid — set TELEGRAM_WEBHOOK_URL"}</li>
        </ul>
        {data.webhook_url && <p className="mt-3 break-all text-sm">Configured callback: <code>{data.webhook_url}</code></p>}
        <p className="mt-3 text-sm">Set these values in the master’s private environment file and restart <code>9r serve</code>. A loopback dashboard can be tested locally; receiving Telegram updates requires a public HTTPS master callback.</p>
        <p className="mt-3 text-sm">Configured values and a registered webhook do not prove this callback is reachable or that messages are being delivered.</p>{!data.configured.transport && <p className="mt-2 text-sm">Configure the bot token and transport before checking registration.</p>}<div className="mt-4"><Button disabled={disabled || !data.configured.transport} onClick={() => run("probe", async () => {
          const result = await request(`${endpoint}/probe`, session, {}); setProbe(result); return "Bot identity and webhook registration checked. Confirm message delivery separately below.";
        })}>{busy === "probe" ? "Checking…" : "Check bot identity and registration"}</Button></div>
        {probe && <div className="mt-4 space-y-1 text-sm" aria-label="Bot connection status">
          <p>Bot: <a className="underline" href={`https://t.me/${probe.bot.username}`} target="_blank" rel="noopener noreferrer">@{probe.bot.username}</a></p>
          <p>Webhook: {probe.webhook.registered ? (probe.webhook.matches_configured ? "registered to configured callback" : "registered to a different callback") : "not registered"}</p>
          <p>Pending updates: {probe.webhook.pending_update_count}</p>
          {probe.webhook.has_error && <p>Last recorded delivery error: {probe.webhook.last_error_date ? new Date(probe.webhook.last_error_date * 1000).toLocaleString() : "time unavailable"}. Telegram retains this history after recovery. Pending updates above show the current backlog.</p>}
        </div>}
      </Card>
      <Card title="2. People allowed to use the bot">
        <p className="mb-4 text-sm">Add each person’s positive numeric Telegram user ID and choose their Forest account. Usernames and group IDs are not accepted. Only people on this list can use the bot; environment allowlists, when set, restrict it further. An ID in the environment still needs this account link. {passwordMode ? "Password mode allows your signed-in administrator session to add or revoke access without MFA." : "MFA mode requires current authenticator verification to add or revoke access."}</p>
        {!allowed && <p className="mb-3 text-sm">Adding or revoking access is locked. {passwordMode ? <>Refresh Telegram status or <a className="underline" href="/login">sign in again</a> to restore the session allowance.</> : <><a className="underline" href="#authenticator">Add or verify an authenticator</a> first, then refresh Telegram status.</>}</p>}<form className="space-y-4" onSubmit={(event) => {
          event.preventDefault(); run("link", async () => {
            await request(`${endpoint}/bindings`, session, { user_id: accountId, telegram_user_id: numericId() });
            return "Telegram access added. That person must open the bot and send /start.";
          });
        }}>
          <Input id="telegram-user-id" name="telegram_user_id" label="Numeric Telegram user ID" inputMode="numeric" pattern="[1-9][0-9]*" required value={telegramId} onChange={(event) => setTelegramId(event.target.value.trim())} />
          <label className="block">Forest account<ClusterSelect className="block w-full rounded border border-border bg-surface-2 p-2" value={accountId} onChange={(event) => setAccountId(event.target.value)} required><option value="">Choose administrator or operator</option>{data.accounts?.map((account) => <option key={account.id} value={account.id}>{account.display_name || account.email || account.id}{account.id === session.id ? " (you)" : ""}</option>)}</ClusterSelect></label>
          <Button type="submit" disabled={disabled || !allowed || !accountId}>{busy === "link" ? "Adding…" : "Allow Telegram ID"}</Button>
        </form>
        {data.bindings.length ? <ul className="mt-4 divide-y divide-border" aria-label="Allowed Telegram people">{data.bindings.map((binding) => <li key={binding.telegram_user_id} className="py-3 space-y-2">
          <p><strong>{binding.telegram_user_id}</strong> · {binding.display_name || binding.email || binding.user_id}{binding.own ? " (you)" : ""} · {binding.active ? (binding.allowed ? "allowed" : "blocked by environment allowlist") : "revoked"}</p>
          <p className="text-sm">{hasSensitiveActionAllowance(binding, now) ? `Commands authorized until ${formatDate(binding.sensitive_actions_expires_at)}.` : "No current authorization for commands that change the cluster."}</p>
          {binding.active && <div className="flex gap-3"><Button size="sm" disabled={disabled} onClick={() => { setTelegramId(String(binding.telegram_user_id)); setAccountId(binding.user_id); }}>Select ID</Button><Button size="sm" variant="outline" disabled={disabled || !allowed} onClick={() => run("revoke", async () => { await request(`${endpoint}/bindings/${binding.telegram_user_id}`, session, {}, "DELETE"); return "Access revoked, including command authorization and pending confirmations."; })}>Revoke access</Button></div>}
        </li>)}</ul> : <p className="mt-4 text-sm">No Telegram IDs are allowed yet.</p>}
      </Card>
      <Card title="3. Authorize and verify delivery">
        <p className="mb-4 text-sm">{allowed ? `This administrator session allows sensitive actions until ${formatDate(data.sensitive_actions_expires_at)}.` : "Sensitive actions are locked until this session meets the configured policy."} {hasCurrentMfa(data, now) ? `MFA is verified until ${formatDate(data.mfa_expires_at)}.` : "MFA is not currently verified."} {passwordMode ? "MFA is optional in password mode." : "MFA mode requires current authenticator verification."} Select one of your own active IDs above. Each person authorizes only their own session; adding another person does not grant them your authority. Telegram commands that change the cluster require your linked, current administrator session and a single-use confirmation that expires after two minutes. Read commands include <code>/status</code>, <code>/nodes</code>, <code>/models</code>, and <code>/jobs</code>.</p>
        {!(linked?.allowed && linked?.active && linked?.own) && <p className="mb-3 text-sm">To authorize commands or send a test, select an active, allowed Telegram ID linked to your own Forest account in step 2.</p>}
        {(!data.configured.transport || !data.configured.webhook_url || !data.configured.webhook_secret) && <p className="mb-3 text-sm">Webhook registration is locked until the bot transport, callback URL and webhook secret are configured in step 1.</p>}
        <div className="flex flex-wrap items-start gap-3">
          <Button disabled={disabled || !allowed || !(linked?.allowed && linked?.active && linked?.own)} onClick={() => run("authorize", async () => {
            const result = await request("/api/cluster/auth/telegram/authorize", session, { telegram_user_id: numericId() });
            return `Telegram commands authorized until ${new Date(result.expires_at).toLocaleString()}.`;
          })}>{busy === "authorize" ? "Authorizing…" : "Authorize my Telegram commands"}</Button>
          <Button disabled={disabled || !allowed || !data.configured.transport || !data.configured.webhook_url || !data.configured.webhook_secret} onClick={() => run("webhook", async () => {
            await request(`${endpoint}/webhook`, session, {});
            setProbe(null); return "Webhook registered. Check bot identity and registration again to inspect Telegram’s current delivery status.";
          })}>{busy === "webhook" ? "Registering…" : "Register webhook and command menu"}</Button>
          <Button disabled={disabled || !allowed || !data.configured.transport || !(linked?.allowed && linked?.active && linked?.own)} onClick={() => run("test", async () => {
            const result = await request(`${endpoint}/test`, session, { telegram_user_id: numericId() });
            return `Test message queued (outbox ${result.outbox_id}). Check your private bot chat; the master retries failed delivery.`;
          })}>{busy === "test" ? "Queueing…" : "Send me a test message"}</Button>
        </div>
      </Card>
    </>}
  </section>;
}
