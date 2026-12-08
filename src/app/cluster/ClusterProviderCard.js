"use client";

import { useEffect, useState } from "react";
import Link from "next/link";
import { Card } from "@/shared/components";

export default function ClusterProviderCard() {
  const [value, setValue] = useState(null);
  const [error, setError] = useState("");
  useEffect(() => {
    const controller = new AbortController();
    async function load() {
      try {
        const responses = await Promise.all(["/v1/admin/workers", "/api/cluster/models"].map(path => fetch(path, { credentials: "same-origin", cache: "no-store", signal: controller.signal })));
        if (responses.some(response => !response.ok)) throw new Error("Cluster status is unavailable. Open Cluster to check PostgreSQL and your account permissions.");
        const [fleet, catalogue] = await Promise.all(responses.map(response => response.json()));
        setValue({ workers: fleet.workers, models: catalogue.models }); setError("");
      } catch (failure) { if (!controller.signal.aborted) setError(failure.message); }
    }
    load(); const timer = setInterval(load, 10000);
    return () => { controller.abort(); clearInterval(timer); };
  }, []);
  return <section aria-label="Cluster provider"><Card title="Forest Cluster · internal provider"><div className="space-y-3"><p className="text-sm text-text-muted">Routes exact signed model versions to your connected workers through this 9Router master.</p>{error ? <p role="status">{error}</p> : !value ? <p role="status">Loading real fleet status…</p> : <p>{value.workers.filter(worker => worker.status === "online" && worker.runtime_healthy && !worker.drained).length} healthy workers · {value.models.filter(model => model.available).length} available / {value.models.length} registered model versions</p>}<div className="flex flex-wrap gap-4"><Link className="underline" href="/cluster">Manage workers</Link><Link className="underline" href="/cluster/models">Models and integrations</Link><Link className="underline" href="/cluster/chat">Open playground</Link><Link className="underline" href="/cluster/deployments?action=EXECUTE_COMMAND">Run worker commands</Link></div></div></Card></section>;
}
