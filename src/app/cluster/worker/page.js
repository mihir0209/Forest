"use client";

import { useEffect, useState } from "react";
import Link from "next/link";
import { WorkerInfo } from "../page";
import { Resource, useResource, useSession } from "../client";
import { isPasswordMode } from "../securityPolicy";

const workerIdPattern = /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/;

export default function WorkerPage() {
  const [id, setId] = useState("");
  const session = useSession();
  useEffect(() => {
    setId(new URLSearchParams(window.location.search).get("id") || "");
  }, []);

  const validId = workerIdPattern.test(id);
  const resource = useResource(validId ? `/v1/admin/workers/${encodeURIComponent(id)}` : null, 5000);
  if (!id) return <p role="status">Select a worker from the fleet.</p>;
  if (!validId) return <p role="alert">Invalid worker ID.</p>;

  return <><Link className="underline" href="/cluster">Back to fleet</Link><h1 className="text-3xl">Worker {id}</h1><Resource resource={resource}>{(worker) => <WorkerInfo worker={worker} />}</Resource>{session.role === "admin" && <div className="space-y-3"><h2 className="text-xl font-semibold">Worker controls</h2><p className="text-sm text-text-muted">Choose an action, review its exact target, and confirm it using your current administrator session. {isPasswordMode(session) ? "Password mode allows sensitive actions after login; authenticators are optional." : "MFA mode also requires a verified authenticator before sensitive actions."}</p><div className="flex flex-wrap gap-3">{[["DRAIN", "Drain worker"], ["RESUME", "Resume worker"], ["RESTART_AGENT", "Restart worker"], ["UPDATE_AGENT", "Update worker"], ["GET_STATUS", "Get status"]].map(([action,label]) => <Link key={action} className="rounded-lg border border-border px-4 py-2 hover:bg-surface-2" href={`/cluster/deployments?worker=${encodeURIComponent(id)}&action=${action}`}>{label}</Link>)}</div></div>}</>;
}
