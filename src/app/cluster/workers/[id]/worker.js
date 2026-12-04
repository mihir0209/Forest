"use client";

import Link from "next/link";
import { WorkerInfo } from "../../page";
import { Resource, useResource, useSession } from "../../client";

export default function Worker({ id }) {
  const resource = useResource(`/v1/admin/workers/${id}`, 5000);
  const session = useSession();
  return <><h1 className="text-3xl">Worker {id}</h1><Resource resource={resource}>{(worker) => <WorkerInfo worker={worker} />}</Resource>{session.role === "admin" && <Link href={`/cluster/deployments?worker=${id}`}>Manage worker with MFA and confirmation</Link>}</>;
}
