"use client";

import Link from "next/link";
import { Card } from "@/shared/components";
import { Resource, useResource } from "./client";

export function WorkerInfo({ worker }) {
  const telemetry = worker.capabilities_json?.telemetry;
  return <div className="space-y-2"><p>{worker.hostname || "Hostname unavailable"} · {worker.drained ? "drained" : worker.status} · Runtime {worker.runtime_healthy ? "healthy" : "unhealthy"}</p><p>VRAM {worker.vram_free_mb} / {worker.vram_total_mb} MiB free · Disk {worker.disk_free_bytes} bytes free · Capacity {worker.capacity}</p>{telemetry?.gpus?.map((gpu, index) => <p key={index}>{gpu.name} · {gpu.temperature_c ?? "Unavailable"} °C · {gpu.utilization_percent ?? "Unavailable"}% · Driver {gpu.driver_version}</p>)}<p>Last heartbeat: {worker.last_heartbeat_at || "Never"}</p><p>Active jobs: {worker.active_jobs?.length || 0}</p>{worker.active_jobs?.map((job) => <Link className="block underline" key={job.job_id} href={`/cluster/jobs?id=${encodeURIComponent(job.job_id)}`}>{job.job_id} · {job.status}</Link>)}<h3>Verified inventory</h3>{worker.inventory?.length ? worker.inventory.map((model) => <p key={`${model.model_id}@${model.version}`}>{model.model_id}@{model.version} · {model.state} · {model.is_loaded ? "loaded" : "unloaded"}</p>) : <p>No verified inventory</p>}</div>;
}

export default function Fleet() {
  const resource = useResource("/v1/admin/workers", 5000);
  return <><h1 className="text-3xl font-semibold">Fleet</h1><Resource resource={resource}>{({ workers }) => <div className="grid md:grid-cols-2 gap-4">{workers.length ? workers.map((worker) => <Card key={worker.id}><h2 className="text-xl"><Link href={`/cluster/worker?id=${encodeURIComponent(worker.id)}`}>{worker.id}</Link></h2><WorkerInfo worker={worker} /></Card>) : <p>No workers enrolled.</p>}</div>}</Resource></>;
}
