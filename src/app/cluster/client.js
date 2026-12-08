"use client";

import { createContext, useCallback, useContext, useEffect, useState } from "react";
import Link from "next/link";
import { usePathname } from "next/navigation";
import { Button, Card, DashboardLayout } from "@/shared/components";
import { installClusterCsrfFetch } from "@/shared/utils/clusterCsrf.mjs";

const Session = createContext(null);
export const useSession = () => useContext(Session);
export const landing = (session) => session.role === "admin" ? "/dashboard" : session.role === "user" ? "/cluster/chat" : "/cluster";

export async function request(path, session, body, method = "POST", signal, extraHeaders = {}) {
  const response = await fetch(path, {
    method: body === undefined ? "GET" : method,
    credentials: "same-origin", cache: "no-store", signal,
    headers: { "Content-Type": "application/json", ...(session?.csrf_token ? { "X-CSRF-Token": session.csrf_token } : {}), ...extraHeaders },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  const data = await response.json().catch(() => ({}));
  if (!response.ok) {
    if (response.status === 401) window.dispatchEvent(new Event("forest-session-expired"));
    throw new Error(`${response.status}: ${data.error?.message || data.error || response.statusText}`);
  }
  return data;
}

export function useResource(path, interval = 0) {
  const session = useSession();
  const [data, setData] = useState(null);
  const [error, setError] = useState("");
  const [revision, setRevision] = useState(0);
  useEffect(() => {
    if (!session || !path) return;
    const controller = new AbortController();
    setData(null);
    const load = () => request(path, session, undefined, undefined, controller.signal)
      .then((value) => { setData(value); setError(""); })
      .catch((failure) => { if (!controller.signal.aborted) setError(failure.message); });
    load();
    const timer = interval ? setInterval(load, interval) : null;
    return () => { controller.abort(); clearInterval(timer); };
  }, [path, session, interval, revision]);
  return { data, error, refresh: () => setRevision((value) => value + 1) };
}

export function Resource({ resource, children }) {
  if (resource.error) return <p role="alert">{resource.error} <button onClick={resource.refresh}>Retry</button></p>;
  if (!resource.data) return <p role="status">Loading…</p>;
  return children(resource.data);
}

export function JsonView({ value }) {
  return <pre className="text-xs whitespace-pre-wrap break-words overflow-auto max-h-96">{JSON.stringify(value, null, 2)}</pre>;
}

export function Action({ label, run, onDone }) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  return <span className="inline-flex flex-col gap-2"><Button disabled={busy} onClick={async () => {
    setBusy(true); setError("");
    try { const result = await run(); onDone?.(result); } catch (failure) { setError(failure.message); }
    finally { setBusy(false); }
  }}>{busy ? "Working…" : label}</Button>{error && <span role="alert">{error}</span>}</span>;
}

export default function ClusterShell({ children }) {
  const [session, setSession] = useState(null);
  const [error, setError] = useState("");
  const pathname = usePathname();
  const refreshSession = useCallback(async () => {
    const value = await request("/api/cluster/auth/session");
    setSession(value);
    return value;
  }, []);
  useEffect(() => {
    let active = true;
    const expired = () => { setSession(null); setError("Your session has expired or was revoked. Sign in again."); };
    window.addEventListener("forest-session-expired", expired);
    refreshSession().catch((failure) => {
      if (active) setError(failure.message.startsWith("401:") ? "Your session has expired or was revoked. Sign in again." : failure.message);
    });
    return () => { active = false; window.removeEventListener("forest-session-expired", expired); };
  }, [refreshSession]);
  useEffect(() => {
    if (!session?.csrf_token) return undefined;
    return installClusterCsrfFetch(session.csrf_token);
  }, [session?.csrf_token]);
  if (error) return <main className="p-10"><p role="alert">{error}</p><a href="/login">Sign in</a></main>;
  if (!session) return <main className="p-10" role="status">Checking session…</main>;
  const fleet = session.role !== "user";
  const denied = (!fleet && ["/cluster", "/cluster/models", "/cluster/deployments", "/cluster/worker"].includes(pathname)) || (!fleet && pathname.startsWith("/cluster/workers/")) || (session.role !== "admin" && ["/cluster/users", "/cluster/audit"].includes(pathname));
  const links = [...(fleet ? [["Fleet", "/cluster"], ["Models", "/cluster/models"], ["Deployments", "/cluster/deployments"]] : []), ["Chat", "/cluster/chat"], ["Jobs", "/cluster/jobs"], ["Security", "/cluster/security"], ...(session.role === "admin" ? [["Users", "/cluster/users"], ["Audit", "/cluster/audit"]] : [])];
  const content = <div className="space-y-6 text-text-main"><header className="border-b border-border pb-4 space-y-3"><div className="flex flex-wrap gap-4 items-center"><strong className="text-lg">9Router Cluster</strong><span className="text-sm text-text-muted">{session.role}</span>{session.role === "admin" && <Link className="text-sm underline" href="/dashboard">Gateway dashboard</Link>}{session.role !== "admin" && <Action label="Sign out" run={() => request("/api/cluster/auth/session", session, {}, "DELETE")} onDone={() => window.location.assign("/login")} />}</div><nav aria-label="Cluster" className="flex flex-wrap gap-2">{links.map(([label, path]) => <Link key={path} href={path} prefetch={false} className={`rounded-lg px-3 py-2 text-sm ${pathname === path ? "bg-primary/10 text-primary font-semibold" : "text-text-muted hover:bg-surface-2"}`} aria-current={pathname === path ? "page" : undefined}>{label}</Link>)}</nav></header>{denied ? <Card><p role="alert">Permission denied for this page.</p><Link href={landing(session)}>Return to your dashboard</Link></Card> : children}</div>;
  return <Session.Provider value={{ ...session, refreshSession }}>{session.role === "admin" ? <DashboardLayout>{content}</DashboardLayout> : <main className="min-h-screen bg-bg p-6"><div className="max-w-7xl mx-auto">{content}</div></main>}</Session.Provider>;
}
