"use client";

import { useEffect, useState } from "react";
import { Button, Card, Input } from "@/shared/components";
import { request, useSession } from "./client";
import TelegramSetup from "./TelegramSetup";

function SecurityAction({ title, label, disabled, children, onSubmit }) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [message, setMessage] = useState("");
  return <Card title={title}><form className="space-y-4" onSubmit={async event => {
    event.preventDefault(); const form = new FormData(event.currentTarget); setBusy(true); setError(""); setMessage("");
    try { setMessage(await onSubmit(form)); } catch (failure) { setError(failure.message); } finally { setBusy(false); }
  }}>{children}<Button type="submit" disabled={disabled || busy}>{busy ? "Working…" : label}</Button>{error && <p role="alert">{error}</p>}{message && <p role="status">{message}</p>}</form></Card>;
}

export default function AccountSecurity() {
  const session = useSession();
  const [enrollment, setEnrollment] = useState(null);
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => { const timer = setInterval(() => setNow(Date.now()), 1000); return () => clearInterval(timer); }, []);
  const expires = session.mfa_expires_at ? new Date(session.mfa_expires_at).getTime() : 0;
  const fresh = session.mfa_enabled && expires > now && new Date(session.mfa_verified_at).getTime() <= now;
  return <><h1 className="text-3xl font-semibold">Account security</h1>

    <nav aria-label="Security sections" className="flex flex-wrap gap-4 text-sm"><a className="underline" href="#authenticator">Authenticator setup and verification</a>{session.role === "admin" && <a className="underline" href="#telegram">Telegram administration</a>}</nav><section id="authenticator" className="space-y-4"><Card title="Authenticator status"><p>A dashboard password lets you sign in. A six-digit authenticator code also proves your approval before running worker commands, changing models, updating agents, managing administrators, or granting Telegram access. Verification lasts up to {session.mfa_ttl_seconds ? `${session.mfa_ttl_seconds / 3600} hours` : "the server-provided limit"}, capped by this browser session’s expiry{session.session_expires_at ? ` (${new Date(session.session_expires_at).toLocaleString()})` : ""}.</p><p className="mt-3 text-sm">Account {session.id} · {session.role} · authenticator {session.mfa_enabled ? "enabled" : "not enrolled"}</p><p role="status" className="mt-2">{fresh ? `Sensitive actions enabled for ${Math.max(0, Math.ceil((expires - now) / 1000))} more seconds.` : session.mfa_enabled ? "Enter a current code from your existing authenticator below to enable sensitive actions." : "Set up your authenticator below, then verify its first code."}</p>{session.mfa_pending && !enrollment && <p className="mt-2 text-sm">An enrollment is pending. Use the secret already shown to you, or create a replacement enrollment below when permitted.</p>}</Card>
    {session.mfa_enabled && <SecurityAction title="Verify your current authenticator" label="Verify code for this session" onSubmit={async form => { const result = await request("/api/cluster/auth/mfa/verify", session, { code: String(form.get("code")) }); await session.refreshSession(); return `Verified for ${result.expires_in} seconds. You can now run the sensitive action.`; }}><Input id="current-mfa-code" name="code" label="Current six-digit code" inputMode="numeric" autoComplete="one-time-code" pattern="[0-9]{6}" minLength={6} maxLength={6} required /><p className="text-sm">Each code can be used once. If a code was already used, wait for your authenticator to display the next one.</p></SecurityAction>}
    <SecurityAction title={session.mfa_enabled ? "Replace your authenticator" : "Set up an authenticator"} label={session.mfa_enabled ? "Create replacement enrollment" : "Create authenticator enrollment"} disabled={session.mfa_enabled && !fresh} onSubmit={async () => { const result = await request("/api/cluster/auth/mfa/enroll", session, {}); setEnrollment(result); await session.refreshSession(); return "Add the secret below to your authenticator, then verify its code to finish."; }}><p>{session.mfa_enabled ? "Verify the current authenticator first to unlock replacement. The current authenticator remains active until you verify the new one." : "Use a TOTP authenticator such as Google Authenticator, Microsoft Authenticator, or Aegis. Create an entry named Forest with the generated secret, a 30-second period, and six digits."}</p></SecurityAction>
    {enrollment && <Card title="Finish authenticator setup"><div className="space-y-4"><p>Save this secret in your authenticator now. It is shown only during this enrollment. Creating another enrollment replaces the previous pending entry; use the latest secret. Enable automatic date, time and time zone on your phone if a current code does not match.</p><code aria-label="Enrollment secret" className="block break-all rounded border border-border p-3">{enrollment.secret}</code>{enrollment.otpauth_uri && <a className="underline" href={enrollment.otpauth_uri}>Open in an installed authenticator</a>}<SecurityAction title="Confirm the new authenticator" label="Finish enrollment" onSubmit={async form => { await request("/api/cluster/auth/mfa/verify", session, { code: String(form.get("code")), enrollment: true }); setEnrollment(null); await session.refreshSession(); return "Authenticator enabled and verified."; }}><Input id="new-mfa-code" name="code" label="Six-digit code from the new entry" inputMode="numeric" autoComplete="one-time-code" pattern="[0-9]{6}" minLength={6} maxLength={6} required /></SecurityAction></div></Card>}
    {session.mfa_enabled && <details><summary className="cursor-pointer">Disable authenticator</summary><SecurityAction title="Disable MFA" label="Disable and sign out all sessions" disabled={!fresh} onSubmit={async () => { await request("/api/cluster/auth/mfa/disable", session, {}); window.location.assign("/login"); return "Disabled."; }}><p>Requires current verification above. This revokes every active dashboard session and removes the authenticator.</p></SecurityAction></details>}
    </section>
    {session.role === "admin" && <details><summary className="font-medium">Advanced: recover a local authenticator</summary><Card title="Local authenticator recovery"><p>If your authenticator is lost or unavailable, stop the local 9r master and run <code className="break-all">9r admin recover-mfa --user-id {session.id} --confirm {session.id}</code> on the same machine as its PostgreSQL environment. This revokes existing sessions and clears the old authenticator. Sign in again, then create and verify a new authenticator in the setup section above.</p></Card></details>}
    {session.role === "admin" && <TelegramSetup />}
  </>;
}
