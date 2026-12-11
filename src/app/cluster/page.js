"use client";

import ClusterSelect from "./ClusterSelect";

import Link from "next/link";
import { useState } from "react";
import { Button, Input, Card } from "@/shared/components";
import { Resource, useResource, useSession, request, formatBytes, formatDate, readableStatus } from "./client";

export function WorkerInfo({ worker }) {
  const telemetry = worker.capabilities_json?.telemetry;
  const current = worker.connected === true && worker.telemetry_current === true;
  const hasGpu = worker.vram_total_mb > 0;
  return <div className="space-y-3 text-sm">
    <p>{worker.hostname || "Hostname unavailable"} · <strong>{readableStatus(worker.status)}</strong>{worker.drained ? " · Drained" : ""}</p>
    <p className="text-text-muted">{current ? worker.runtime_healthy ? "Inference runtime ready" : "Connected; inference runtime not ready" : "Worker disconnected or unavailable. Telemetry below is from its last report."}</p>
    <dl className="grid grid-cols-[auto_1fr] gap-x-4 gap-y-2">
      <dt>{current ? "GPU memory" : "GPU memory (last report)"}</dt><dd>{hasGpu ? `${(worker.vram_free_mb ?? 0).toLocaleString()} / ${worker.vram_total_mb.toLocaleString()} MiB free` : "No GPU memory reported"}</dd>
      <dt>Storage free</dt><dd>{formatBytes(worker.disk_free_bytes)}{!current ? " (last reported)" : ""}</dd>
      <dt>{current ? "Job slots" : "Job slots (last report)"}</dt><dd>{worker.capacity ?? "Not reported"}</dd>
      <dt>Last seen</dt><dd>{formatDate(worker.last_heartbeat_at)}</dd>
      <dt>Active jobs</dt><dd>{current ? worker.active_jobs?.length || 0 : "Unavailable while offline"}</dd>
    </dl>
    {telemetry?.gpus?.map((gpu, index) => <p key={index}>{gpu.name} · {gpu.temperature_c ?? "Unavailable"} °C · {gpu.utilization_percent ?? "Unavailable"}%{!current ? " (last reported)" : ""}</p>)}
    {worker.active_jobs?.map((job) => <Link className="block underline" key={job.job_id} href={`/cluster/jobs?id=${encodeURIComponent(job.job_id)}`}>{job.job_id} · {readableStatus(job.status)}</Link>)}
    <details><summary>{current ? "Verified model inventory" : "Last verified model inventory"} ({worker.inventory?.length || 0})</summary>{worker.inventory?.length ? worker.inventory.map((model) => <p key={`${model.model_id}@${model.version}`}>{model.model_id}@{model.version} · {model.state} · {current && model.is_loaded ? "loaded" : current ? "unloaded" : "load state unavailable while offline"}</p>) : <p>No verified model inventory. Configure an integration or install a signed model to run inference.</p>}</details>
  </div>;
}

export default function Fleet() {
  const session = useSession();
  const [query, setQuery] = useState("");
  const [filter, setFilter] = useState("online");
  const [controlUrl, setControlUrl] = useState("");
  const [workerId, setWorkerId] = useState("");
  const [enrollment, setEnrollment] = useState(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const resource = useResource("/v1/admin/workers", 5000);
  return <><h1 className="text-3xl font-semibold">Fleet</h1><p className="text-text-muted">Enroll a machine, configure its approved inference integration, then submit a job from Chat. Each worker makes an outbound encrypted connection to this master.</p>{session.role === "admin" && <details open={!resource.data?.workers?.length || Boolean(enrollment)} className="rounded-xl border border-border bg-bg p-4"><summary className="font-semibold">Add a worker</summary><form className="space-y-3" onSubmit={async (event) => {
    event.preventDefault(); setBusy(true); setError(""); setEnrollment(null);
    const url = new URL("/ws/v1/workers", window.location.origin); url.protocol = url.protocol === "https:" ? "wss:" : "ws:"; setControlUrl(url.href);
    try { const result = await request("/v1/admin/workers/enroll", session, { worker_id: workerId }); setEnrollment({ ...result, workerId }); resource.refresh(); }
    catch (failure) { setError(failure.message); } finally { setBusy(false); }
  }}><Input label="Worker ID" id="enroll-worker-id" value={workerId} onChange={(event) => setWorkerId(event.target.value.trim())} pattern="[A-Za-z0-9][A-Za-z0-9_-]{0,63}" required hint="Choose a unique machine name." /><Button type="submit" disabled={busy}>{busy ? "Enrolling…" : "Create enrollment token"}</Button>{error && <p role="alert">{error}</p>}</form>{enrollment && <div className="mt-4 space-y-3"><p>This one-time token expires in {enrollment.expires_in / 60} minutes. Copy it now and paste it only into the worker’s protected stdin prompt.</p><code className="block break-all rounded border border-border p-3">{enrollment.enrollment_token}</code><Button variant="outline" onClick={async () => { try { await navigator.clipboard.writeText(enrollment.enrollment_token); } catch { setError("Clipboard unavailable; select and copy the token above."); } }}>Copy enrollment token</Button><p>On the worker, run:</p><pre className="text-xs whitespace-pre-wrap break-all">{`9r worker init --worker-id ${enrollment.workerId} --control-url ${controlUrl || "CONTROL_URL"} --root C:\\ForestWorker`}</pre><p className="text-sm">The command uses this dashboard’s origin. A localhost or private address only works where that address is reachable; remote workers need the master’s public reachable URL, with WSS over HTTPS.</p><p>Enter the token when prompted. Install the master’s trusted deployment-public.pem, configure the approved runtime or endpoint, then run <code>9r worker run</code>. Use the Windows setup script for automatic startup and restart.</p><Button variant="outline" onClick={() => setEnrollment(null)}>Hide token</Button></div>}</details>}<Resource resource={resource}>{({ workers }) => {
    const online = workers.filter(worker => worker.status === "online").length;
    const visible = workers.filter(worker => (filter === "all" || (filter === "online" ? worker.status === "online" : worker.status !== "online")) && `${worker.id} ${worker.hostname || ""}`.toLowerCase().includes(query.toLowerCase()));
    return <section className="space-y-4" aria-label="Enrolled workers"><p role="status">{workers.length} enrolled · {online} connected · {workers.length - online} disconnected or unavailable · {workers.filter(worker => worker.status === "online" && worker.runtime_healthy && !worker.drained).length} with a ready runtime</p><div className="grid gap-3 sm:grid-cols-2"><Input id="worker-search" label="Find a worker" type="search" value={query} onChange={event => setQuery(event.target.value)} placeholder="Worker ID or hostname" /><label className="block">Connection<ClusterSelect className="block w-full rounded border border-border bg-surface-2 p-2" value={filter} onChange={event => setFilter(event.target.value)}><option value="all">All registrations, including history</option><option value="online">Connected</option><option value="offline">Offline / historical registrations</option></ClusterSelect></label></div><div className="grid md:grid-cols-2 gap-4">{visible.map(worker => <Card key={worker.id}><h2 className="mb-3 text-xl font-semibold"><Link className="underline" href={`/cluster/worker?id=${encodeURIComponent(worker.id)}`}>{worker.id}</Link></h2><WorkerInfo worker={worker} /><Link className="mt-3 inline-block underline" href={`/cluster/deployments?worker=${encodeURIComponent(worker.id)}`}>Worker actions and commands</Link></Card>)}</div>{!visible.length && <p>{workers.length ? "No workers match these filters. Choose All registrations or Offline / historical registrations to inspect older machines, or change the search." : "No workers enrolled. Add your first worker above, then start its native supervisor."}</p>}</section>;
  }}</Resource></>;
}
