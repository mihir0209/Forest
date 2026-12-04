import { Suspense } from "react";
import { JobsPage } from "../surfaces";

export default function Page() {
  return <Suspense fallback={<p role="status">Loading jobs…</p>}><JobsPage /></Suspense>;
}
