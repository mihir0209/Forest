"use client";

import ClusterSelect from "./ClusterSelect";

import { useState } from "react";
import { Button, Card, Input } from "@/shared/components";
import { formatDate, request, Resource, useResource, useSession } from "./client";
import { hasCurrentMfa, hasSensitiveActionAllowance, isPasswordMode, useSecurityTime } from "./securityPolicy";
import TelegramSetup from "./TelegramSetup";

function SecurityAction({ title, label, disabled, children, onSubmit, variant = "primary" }) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [message, setMessage] = useState("");
  return <Card title={title}><form className="space-y-4" onSubmit={async event => {
    event.preventDefault();
    if (disabled || busy) return;
    const element = event.currentTarget;
    const form = new FormData(element);
    if (form.has("code") && !/^[0-9]{6}$/.test(String(form.get("code")))) {
      setError("Enter a current six-digit authenticator code."); setMessage(""); return;
    }
    setBusy(true); setError(""); setMessage("");
    try { setMessage(await onSubmit(form)); element.reset(); }
    catch (failure) { setError(failure.message); }
    finally { setBusy(false); }
  }}><fieldset className="space-y-4" disabled={disabled || busy}>{children}<Button type="submit" variant={variant} disabled={disabled || busy}>{busy ? "Working…" : label}</Button></fieldset>{error && <p role="alert">{error}</p>}{message && <p role="status">{message}</p>}</form></Card>;
}

function CodeInput({ id, label }) {
  return <Input id={id} name="code" label={label} inputMode="numeric" autoComplete="one-time-code" pattern="[0-9]{6}" minLength={6} maxLength={6} required aria-required="true" />;
}

export default function AccountSecurity() {
  const session = useSession();
  const resource = useResource("/api/cluster/auth/mfa/authenticators");
  const [enrollment, setEnrollment] = useState(null);
  const [working, setWorking] = useState(false);
  const [notice, setNotice] = useState("");
  const now = useSecurityTime();
  const passwordMode = isPasswordMode(session);
  const allowed = hasSensitiveActionAllowance(session, now);
  const fresh = hasCurrentMfa(session, now);
  const authenticators = resource.data?.authenticators || [];
  const active = authenticators.filter(entry => entry.state === "active");
  const hasActive = session.mfa_enabled === true || active.length > 0;
  const managementLocked = hasActive && !allowed;
  const unavailable = !resource.data || Boolean(resource.error) || resource.loading;
  const disabled = working || unavailable;
  const max = resource.data?.max_authenticators;
  const atLimit = !Number.isInteger(max) || max < 1 || authenticators.length >= max;

  async function run(work) {
    setWorking(true); setNotice("");
    try { return await work(); }
    finally { setWorking(false); }
  }
  async function refresh() {
    resource.refresh();
    await session.refreshSession();
  }

  return <><h1 className="text-3xl font-semibold">Account security</h1>
    <nav aria-label="Security sections" className="flex flex-wrap gap-4 text-sm"><a className="underline" href="#authenticator">Authenticators and verification</a>{session.role === "admin" && <a className="underline" href="#telegram">Telegram administration</a>}</nav>
    <section id="authenticator" aria-label="Authenticators and verification" className="space-y-4">
      <Card title="Authenticator status">
        <p>{passwordMode ? "Password mode: signing in is sufficient for dashboard operations permitted by your role. Authenticators are optional; enrolling one does not make codes mandatory in this mode." : "MFA mode: sensitive dashboard actions require a verified authenticator for this session, in addition to the role required for that action. Add and confirm your first authenticator below if you have not enrolled one."}</p>
        <p className="mt-3 text-sm">Dashboard sessions last 48 hours. Real MFA verification lasts up to 48 hours, capped by this session’s expiry ({formatDate(session.session_expires_at)}).</p>
        <p className="mt-3 text-sm">Account {session.id} · {session.role} · authenticator {session.mfa_enabled ? "enabled" : "not enrolled"}{session.mfa_pending ? " · pending enrollment" : ""}</p>
        <p role="status" className="mt-2">{allowed ? `This session meets the sensitive-action policy until ${formatDate(session.sensitive_actions_expires_at)}. Your role determines which actions you can perform.` : passwordMode ? "This session’s sensitive-action allowance is unavailable or expired. Sign in again before sensitive actions." : hasActive ? "Verify a current code from an active authenticator below to enable sensitive actions." : "Add and confirm your first authenticator to enable sensitive actions. Initial enrollment is available before verification."}</p>
        <p className="mt-2 text-sm">{fresh ? `MFA is verified for this session until ${formatDate(session.mfa_expires_at)}.` : "MFA is not currently verified for this session."}</p>
      </Card>
      {notice && <p role="status">{notice}</p>}
      {hasActive && <SecurityAction title="Verify an active authenticator" label="Verify code for this session" disabled={disabled} onSubmit={form => run(async () => {
        const authenticatorId = String(form.get("authenticator_id") || "");
        const result = await request("/api/cluster/auth/mfa/verify", session, { code: String(form.get("code")), ...(authenticatorId ? { authenticator_id: authenticatorId } : {}) });
        await refresh();
        return `MFA verified until ${formatDate(result.expires_at)}. Your role still determines which actions you can perform.`;
      })}>
        <label className="block">Authenticator<ClusterSelect name="authenticator_id" className="block w-full rounded border border-border bg-surface-2 p-2" defaultValue=""><option value="">Any active authenticator</option>{active.map(entry => <option key={entry.id} value={entry.id}>{entry.name}</option>)}</ClusterSelect></label>
        <CodeInput id="current-mfa-code" label="Current six-digit code" />
        <p className="text-sm">Use a code from an active entry, not a pending enrollment. Each code can be used once per authenticator. If it was already used, wait for the next code.</p>
      </SecurityAction>}
      {managementLocked && <p className="text-sm">{passwordMode ? "Sign in again to restore this session’s allowance before changing authenticators." : "Verify an active authenticator above before adding, confirming, removing, or disabling authenticators in MFA mode."}</p>}
      <SecurityAction title="Add an authenticator" label="Create authenticator enrollment" disabled={disabled || managementLocked || atLimit || Boolean(enrollment)} onSubmit={form => run(async () => {
        const name = String(form.get("name") || "").trim();
        if (!name) throw new Error("Enter a name for this authenticator.");
        const result = await request("/api/cluster/auth/mfa/enroll", session, { name });
        setEnrollment({ id: result.authenticator_id, name: result.name, secret: result.secret, uri: result.otpauth_uri });
        await refresh();
        return "Save the new secret below, then confirm the matching named pending entry.";
      })}>
        <Input id="authenticator-name" name="name" label="Authenticator name" maxLength={64} required hint="Use a name you recognize, such as Personal phone or Backup tablet (1–64 characters)." />
        <p className="text-sm">Each entry has its own secret for this Forest account. Adding one keeps all existing entries. Use an RFC6238 TOTP app with SHA1, six digits and a 30-second period. {Number.isInteger(max) ? `Up to ${max} authenticators, including pending entries, can be stored.` : "Loading the account’s authenticator limit…"}</p>
        {atLimit && resource.data && <p className="text-sm">The authenticator limit has been reached. Remove an unused entry before adding another.</p>}
        {enrollment && <p className="text-sm">Save and dismiss the displayed secret, or confirm its entry, before creating another enrollment.</p>}
      </SecurityAction>
      {enrollment && <Card title={`Save the secret for ${enrollment.name}`}><div className="space-y-4">
        <p>This secret is shown only now. Save it privately in your authenticator before dismissing it or leaving this page. The pending entry remains available for confirmation after reload, but its secret cannot be shown again.</p>
        <code aria-label={`Enrollment secret for ${enrollment.name}`} className="block break-all rounded border border-border p-3">{enrollment.secret}</code>
        {enrollment.uri && <details><summary>Provisioning URI for manual import</summary><code aria-label={`Provisioning URI for ${enrollment.name}`} className="mt-2 block break-all rounded border border-border p-3">{enrollment.uri}</code></details>}
        <p className="text-sm">Confirm {enrollment.name} in the pending list below. If a current code does not match, enable automatic date, time and time zone on your phone.</p>
        <Button type="button" variant="outline" disabled={working} onClick={() => setEnrollment(null)}>I saved it — dismiss secret</Button>
      </div></Card>}
      <Resource resource={resource}>{() => <Card title="Your authenticators">
        <p className="mb-3 text-sm">{authenticators.length} of {max} entries. Active entries can verify this session. Pending entries must be confirmed using their own saved secret.</p>
        {authenticators.length ? <ul aria-label="Your authenticators" className="divide-y divide-border">{authenticators.map(entry => <li key={entry.id} className="space-y-3 py-4">
          <h3 className="font-semibold">{entry.name} · {entry.state === "active" ? "Active" : "Pending confirmation"}</h3>
          <p className="break-all text-xs text-text-muted">ID: {entry.id}</p>
          <p className="text-sm">Added {formatDate(entry.created_at)} · Confirmed {formatDate(entry.confirmed_at)} · Last used {formatDate(entry.last_used_at)}</p>
          {entry.state === "pending" && <SecurityAction title={`Confirm ${entry.name}`} label={`Confirm ${entry.name}`} disabled={disabled || managementLocked} onSubmit={form => run(async () => {
            await request("/api/cluster/auth/mfa/confirm", session, { authenticator_id: entry.id, code: String(form.get("code")) });
            if (enrollment?.id === entry.id) setEnrollment(null);
            setNotice(`${entry.name} is active and this session is MFA verified. Other sessions must verify again when MFA is required.`);
            await refresh();
            return "Authenticator confirmed.";
          })}>
            <p className="text-sm">Use the code from the entry you created for {entry.name}. If you did not save its secret, remove this pending entry and add a new one.</p>
            <CodeInput id={`confirm-${entry.id}`} label={`Six-digit code for ${entry.name}`} />
          </SecurityAction>}
          <details><summary className="cursor-pointer">Remove {entry.name}</summary><SecurityAction title={`Remove ${entry.name}`} label={`Remove ${entry.name}`} variant="danger" disabled={disabled || managementLocked} onSubmit={() => run(async () => {
            const result = await request(`/api/cluster/auth/mfa/authenticators/${encodeURIComponent(entry.id)}`, session, {}, "DELETE");
            if (enrollment?.id === entry.id) setEnrollment(null);
            if (result.sessions_revoked === true) { window.location.assign("/login"); return "Authenticator removed. Sign in again."; }
            setNotice(result.assurance_invalidated ? `Removed ${entry.name}. MFA verification was cleared for all sessions.${passwordMode ? " Login remains sufficient in password mode." : " Verify a remaining active authenticator before sensitive actions."}` : `Removed ${entry.name}. Other authenticators remain available.`);
            await refresh();
            return "Authenticator removed.";
          })}>
            <p>{entry.state === "active" ? "Removing an active authenticator clears MFA verification for all sessions. Removing the last active authenticator also signs out every account session. Other pending entries remain." : "This removes only this pending entry. Existing active authenticators and their verification remain unchanged."}</p>
            <label className="flex gap-2"><input type="checkbox" required />Remove {entry.name} from my account.</label>
          </SecurityAction></details>
        </li>)}</ul> : <p>No authenticators have been added.</p>}
      </Card>}</Resource>
      {authenticators.length > 0 && <details><summary className="cursor-pointer">Disable all authenticators</summary><SecurityAction title="Disable all authenticators" label="Disable all and sign out every session" variant="danger" disabled={disabled || managementLocked} onSubmit={() => run(async () => {
        const result = await request("/api/cluster/auth/mfa/disable", session, {});
        setEnrollment(null);
        if (result.sessions_revoked === true) { window.location.assign("/login"); return "Authenticators disabled. Sign in again."; }
        await refresh();
        return "All authenticators disabled.";
      })}>
        <p>This deletes every active and pending authenticator and revokes every account session in either mode. Sign in again afterward.{passwordMode ? " Authenticators remain optional in password mode." : " Enroll a new authenticator before sensitive actions in MFA mode."}</p>
        <label className="flex gap-2"><input type="checkbox" required />Delete all my authenticators and sign out every session.</label>
      </SecurityAction></details>}
    </section>
    {session.role === "admin" && <details><summary className="font-medium">Advanced: recover local authenticators</summary><Card title="Local authenticator recovery"><p>If all authenticators are lost or unavailable, stop the local 9r master and run <code className="break-all">9r admin recover-mfa --user-id {session.id} --confirm {session.id}</code> on the same machine as its PostgreSQL environment. This revokes existing sessions and clears all authenticators. Sign in again, then add and confirm a new authenticator above.</p></Card></details>}
    {session.role === "admin" && <TelegramSetup />}
  </>;
}
