"use client";

import { createContext, useCallback, useContext, useEffect, useState } from "react";
import Link from "next/link";
import { usePathname } from "next/navigation";
import { Button, Card, DashboardLayout } from "@/shared/components";
import { installClusterCsrfFetch } from "@/shared/utils/clusterCsrf.mjs";
import { demoResponse, isClusterDemo } from "./demoData.mjs";

const Session = createContext(null);
export const useSession = () => useContext(Session);
export const landing = (session) => session.role === "admin" ? "/dashboard" : session.role === "user" ? "/cluster/chat" : "/cluster";

export async function request(path, session, body, method = "POST", signal, extraHeaders = {}) {
  if (isClusterDemo() && path !== "/api/cluster/auth/session") {
    if (body !== undefined) throw new Error("Sample preview is read-only. Open /cluster?demo=0 to use live data.");
    const sample = demoResponse(path);
    if (sample !== undefined) return sample;
  }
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
  const [loaded, setLoaded] = useState(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [revision, setRevision] = useState(0);
  useEffect(() => {
    if (!session || !path) return;
    const controller = new AbortController();
    let pending = false;
    const load = async () => {
      if (pending) return;
      pending = true; setLoading(true);
      try {
        const value = await request(path, session, undefined, undefined, controller.signal);
        if (!controller.signal.aborted) { setLoaded({ path, value }); setError(""); }
      } catch (failure) { if (!controller.signal.aborted) setError(failure.message); }
      finally { pending = false; if (!controller.signal.aborted) setLoading(false); }
    };
    load();
    const timer = interval ? setInterval(load, interval) : null;
    return () => { controller.abort(); clearInterval(timer); };
  }, [path, session, interval, revision]);
  return { data: loaded?.path === path ? loaded.value : null, error, loading, refresh: () => setRevision((value) => value + 1) };
}

export function Resource({ resource, children }) {
  return <>{resource.error && <p role="alert" className="rounded border border-border p-3 text-sm">{resource.loading ? "Retrying this information…" : "Could not refresh this information."} {resource.data ? "Showing the last successful response. Your input is preserved. " : ""}{resource.error} <button type="button" className="underline" onClick={resource.refresh}>Retry</button></p>}{resource.data ? children(resource.data) : !resource.error && <p role="status">Loading information…</p>}</>;
}

export function JsonView({ value }) {
  return <pre className="text-xs whitespace-pre-wrap break-words overflow-auto max-h-96">{JSON.stringify(value, null, 2)}</pre>;
}

export function Action({ label, run, onDone, disabled = false }) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [done, setDone] = useState(false);
  return <span className="inline-flex flex-col gap-2"><Button disabled={disabled || busy} onClick={async () => {
    if (disabled || busy) return;
    setBusy(true); setError(""); setDone(false);
    try { const result = await run(); onDone?.(result); setDone(true); } catch (failure) { setError(failure.message); }
    finally { setBusy(false); }
  }}>{busy ? "Working…" : label}</Button>{error && <span role="alert">{error}</span>}{done && <span role="status" className="text-sm">{label.startsWith("Refresh") ? "Refresh requested." : `${label} completed.`}</span>}</span>;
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
  const links = [...(fleet ? [["Fleet", "/cluster"], ["Models & storage", "/cluster/models"], ["Operations", "/cluster/deployments"]] : []), ["Chat", "/cluster/chat"], ["Jobs", "/cluster/jobs"], ["Security", "/cluster/security"], ...(session.role === "admin" ? [["Telegram", "/cluster/security#telegram"], ["Users", "/cluster/users"], ["Audit", "/cluster/audit"]] : [])];
  const content = <div className="cluster-workspace min-w-0 text-text-main">
    <header className="cluster-shell-header">
      <div className="cluster-shell-heading">
        <div><p className="cluster-eyebrow">Workspace</p><strong>9Router Cluster</strong><p className="cluster-shell-subtitle">Workers, models, jobs, and account controls</p></div>
        <div className="cluster-shell-actions"><span className="cluster-role">{session.role}</span>{session.role === "admin" && <Link className="cluster-gateway-link" href="/dashboard" prefetch={false}>Gateway dashboard <span aria-hidden="true">↗</span></Link>}{session.role !== "admin" && <Action label="Sign out" run={() => request("/api/cluster/auth/session", session, {}, "DELETE")} onDone={() => window.location.assign("/login")} />}</div>
      </div>
      <nav aria-label="Cluster" className="cluster-nav">{links.map(([label, path]) => { const active = pathname === path || (path === "/cluster" && pathname === "/cluster/worker"); return <Link key={path} href={path} prefetch={false} className={active ? "cluster-nav-link cluster-nav-link-active" : "cluster-nav-link"} aria-current={active ? "page" : undefined}>{label}</Link>; })}</nav>
    </header>
    {isClusterDemo() && <div className="cluster-demo-banner" role="status"><strong>Sample preview</strong><span>Showing illustrative records. Changes are disabled.</span><a href="/cluster?demo=0">Return to live data</a></div>}
    <div className="cluster-page">{denied ? <Card><p role="alert">Permission denied for this page.</p><Link href={landing(session)} prefetch={false}>Return to your dashboard</Link></Card> : children}</div>
  </div>;
  return <Session.Provider value={{ ...session, refreshSession }}>{session.role === "admin" ? <DashboardLayout>{content}</DashboardLayout> : <main className="min-h-screen bg-bg p-6"><div className="max-w-7xl mx-auto">{content}</div></main>}</Session.Provider>;
}

export function formatDate(value) {
  if (!value) return "Not recorded";
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? "Unknown date" : date.toLocaleString(undefined, { dateStyle: "medium", timeStyle: "short" });
}

export function formatBytes(value) {
  if (value == null || !Number.isFinite(Number(value)) || Number(value) < 0) return "Unavailable";
  const bytes = Number(value);
  if (!bytes) return "0 B";
  const unit = Math.min(4, Math.floor(Math.log(bytes) / Math.log(1024)));
  return `${(bytes / 1024 ** unit).toLocaleString(undefined, { maximumFractionDigits: 1 })} ${["B", "KiB", "MiB", "GiB", "TiB"][unit]}`;
}

export function readableStatus(value) {
  return String(value || "Unknown").toLowerCase().replaceAll("_", " ").replace(/^./, char => char.toUpperCase());
}
