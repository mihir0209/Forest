"use client";

import Link from "next/link";
import { useState } from "react";
import { Button, Input, Card } from "@/shared/components";
import { Resource, useResource, useSession, request } from "./client";

export function WorkerInfo({ worker }) {
  const telemetry = worker.capabilities_json?.telemetry;
  return <div className="space-y-2"><p>{worker.hostname || "Hostname unavailable"} · {worker.drained ? "drained" : worker.status} · Runtime {worker.runtime_healthy ? "healthy" : "unhealthy"}</p><p>VRAM {worker.vram_free_mb} / {worker.vram_total_mb} MiB free · Disk {worker.disk_free_bytes} bytes free · Capacity {worker.capacity}</p>{telemetry?.gpus?.map((gpu, index) => <p key={index}>{gpu.name} · {gpu.temperature_c ?? "Unavailable"} °C · {gpu.utilization_percent ?? "Unavailable"}% · Driver {gpu.driver_version}</p>)}<p>Last heartbeat: {worker.last_heartbeat_at || "Never"}</p><p>Active jobs: {worker.active_jobs?.length || 0}</p>{worker.active_jobs?.map((job) => <Link className="block underline" key={job.job_id} href={`/cluster/jobs?id=${encodeURIComponent(job.job_id)}`}>{job.job_id} · {job.status}</Link>)}<h3>Verified inventory</h3>{worker.inventory?.length ? worker.inventory.map((model) => <p key={`${model.model_id}@${model.version}`}>{model.model_id}@{model.version} · {model.state} · {model.is_loaded ? "loaded" : "unloaded"}</p>) : <p>No verified inventory</p>}</div>;
}

export default function Fleet() {
  const session = useSession();
  const [workerId, setWorkerId] = useState("");
  const [enrollment, setEnrollment] = useState(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const resource = useResource("/v1/admin/workers", 5000);
  return <><h1 className="text-3xl font-semibold">Fleet</h1><p className="text-text-muted">Enroll a machine, configure its approved inference integration, then submit a job from Chat. Each worker makes an outbound encrypted connection to this master.</p>{session.role === "admin" && <Card title="Add a worker"><form className="space-y-3" onSubmit={async (event) => {
    event.preventDefault(); setBusy(true); setError(""); setEnrollment(null);
    try { const result = await request("/v1/admin/workers/enroll", session, { worker_id: workerId }); setEnrollment({ ...result, workerId }); resource.refresh(); }
    catch (failure) { setError(failure.message); } finally { setBusy(false); }
  }}><Input label="Worker ID" id="enroll-worker-id" value={workerId} onChange={(event) => setWorkerId(event.target.value.trim())} pattern="[A-Za-z0-9][A-Za-z0-9_-]{0,63}" required hint="Choose a unique machine name." /><Button type="submit" disabled={busy}>{busy ? "Enrolling…" : "Create enrollment token"}</Button>{error && <p role="alert">{error}</p>}</form>{enrollment && <div className="mt-4 space-y-3"><p>This one-time token expires in {enrollment.expires_in / 60} minutes. Copy it now and paste it only into the worker’s protected stdin prompt.</p><code className="block break-all rounded border border-border p-3">{enrollment.enrollment_token}</code><Button variant="outline" onClick={async () => { try { await navigator.clipboard.writeText(enrollment.enrollment_token); } catch { setError("Clipboard unavailable; select and copy the token above."); } }}>Copy enrollment token</Button><p>On the worker, run:</p><pre className="text-xs whitespace-pre-wrap break-all">{`9r worker init --worker-id ${enrollment.workerId} --control-url wss://YOUR_PUBLIC_MASTER/ws/v1/workers --root C:\\ForestWorker`}</pre><p>Enter the token when prompted. Install the master’s trusted deployment-public.pem, configure the approved runtime or endpoint, then run <code>9r worker run</code>. Use the Windows setup script for automatic startup and restart.</p><Button variant="outline" onClick={() => setEnrollment(null)}>Hide token</Button></div>}</Card>}<Resource resource={resource}>{({ workers }) => <div className="grid md:grid-cols-2 gap-4">{workers.length ? workers.map((worker) => <Card key={worker.id}><h2 className="text-xl"><Link href={`/cluster/worker?id=${encodeURIComponent(worker.id)}`}>{worker.id}</Link></h2><WorkerInfo worker={worker} /></Card>) : <p>No workers enrolled. Add your first worker above, then start its native supervisor.</p>}</div>}</Resource></>;
}
