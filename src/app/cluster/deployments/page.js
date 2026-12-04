import { Suspense } from "react";
import { DeploymentsPage } from "../surfaces";

export default function Page() {
  return <Suspense fallback={<p role="status">Loading deployment…</p>}><DeploymentsPage /></Suspense>;
}
