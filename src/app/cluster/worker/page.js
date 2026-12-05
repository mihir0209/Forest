"use client";

import { useEffect, useState } from "react";
import Link from "next/link";
import { WorkerInfo } from "../page";
import { Resource, useResource, useSession } from "../client";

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

  return <><h1 className="text-3xl">Worker {id}</h1><Resource resource={resource}>{(worker) => <WorkerInfo worker={worker} />}</Resource>{session.role === "admin" && <Link href={`/cluster/deployments?worker=${encodeURIComponent(id)}`}>Manage worker with MFA and confirmation</Link>}</>;
}
