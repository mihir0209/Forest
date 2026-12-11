"use client";

import ClusterSelect from "./ClusterSelect";

import { useState } from "react";
import { Button, Card, Input } from "@/shared/components";
import { JsonView, request, useResource, useSession } from "./client";
import { hasSensitiveActionAllowance, isPasswordMode, useSecurityTime } from "./securityPolicy";

export const availabilityText = (model) => ({
  ready: "Ready for a job",
  no_verified_worker: "No worker has verified this exact model version. Check its local endpoint or install the signed model.",
  workers_offline_busy_or_ineligible: "Workers are offline, busy, drained, unhealthy, or short of resources.",
  media_storage_unavailable: "Configure S3/R2 media storage on the master before generating paid media.",
  deprecated: "This version is deprecated and cannot accept new jobs.",
}[model?.availability_reason] || (model?.available ? "Ready for a job" : "Availability has not been confirmed."));

export function ModelProvenance({ model }) {
  return <div className="space-y-1 text-sm">
    <p>{model.runtime || "Runtime unavailable"} · {model.runtime_version || "Version unavailable"}</p>
    {model.upstream_model && <p className="break-all">Exact upstream model: <strong>{model.upstream_model}</strong></p>}
    <p>{availabilityText(model)}</p>
    <p>Verified installations: {model.worker_ids?.join(", ") || "none"}. Availability reflects worker registration and capacity; it does not prove every generation endpoint has been tested.</p>
  </div>;
}

function downloadProfile(profile) {
  const url = URL.createObjectURL(new Blob([JSON.stringify(profile, null, 2) + "\n"], { type: "application/json" }));
  const link = document.createElement("a"); link.href = url; link.download = `${profile.model_id}-${profile.version}-endpoint.json`; link.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

export default function ModelRegistration({ onRegistered }) {
  const session = useSession();
  const now = useSecurityTime();
  const allowed = session.role === "admin" && hasSensitiveActionAllowance(session, now);
  const config = useResource("/v1/admin/models/registration-config");
  const [kind, setKind] = useState("endpoint");
  const [workload, setWorkload] = useState("text");
  const [runtime, setRuntime] = useState("llama.cpp");
  const [files, setFiles] = useState([{ path: "", bytes: "", sha256: "", source_id: "" }]);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [registered, setRegistered] = useState(null);
  const changeFile = (index, key, value) => setFiles(files.map((file, n) => n === index ? { ...file, [key]: value } : file));
  const capabilities = workload === "text" ? ["chat", "chat-stream"] : [{ embedding: "embedding", image: "image-generation", video: "video-generation", audio: "audio-speech" }[workload]];

  return <Card title="Register a model or API integration">
    <p className="mb-4 text-sm">The master validates and signs these fields using its private key. Choose a new version when changing a registered model. {isPasswordMode(session) ? "Password mode: your administrator login is sufficient; authenticator verification is optional." : "MFA mode: add or verify an authenticator in Security before registering."}</p>
    {!allowed && <p className="mb-3 text-sm">Registration is locked. <a className="underline" href={isPasswordMode(session) ? "/login" : "/cluster/security"}>{isPasswordMode(session) ? "Sign in again" : "Open Security"}</a> to restore this session’s sensitive-action allowance.</p>}
    {config.error && <p role="alert">{config.error}</p>}
    {config.data && !config.data.signing_ready && <p role="alert">Configure WORKER_SIGNING_PRIVATE_KEY on the master to enable guided registration.</p>}
    <form className="space-y-4" onSubmit={async (event) => {
      event.preventDefault(); if (!allowed || busy) return; const form = new FormData(event.currentTarget); setBusy(true); setError(""); setRegistered(null);
      try {
        const common = { model_id: String(form.get("model_id")).trim(), version: String(form.get("version")).trim(), workload };
        let body;
        if (kind === "endpoint") {
          const upstream = String(form.get("upstream_model")).trim();
          body = { kind, ...common, base_url: String(form.get("base_url")).trim().replace(/\/$/, ""), upstream_model: upstream, credential_file: String(form.get("credential_file")).trim(), response_models: String(form.get("response_models") || upstream).split(/[,\n]/).map(v => v.trim()).filter(Boolean), capabilities: workload === "text" && !form.has("streaming") ? ["chat"] : capabilities, model_discovery: form.get("declared") ? "declared" : "listed", artifact_origins: String(form.get("artifact_origins") || "").split(/[,\n]/).map(v => v.trim()).filter(Boolean) };
        } else {
          const parsed = files.map(file => ({ ...file, bytes: Number(file.bytes) }));
          if (parsed.some(file => !Number.isSafeInteger(file.bytes) || file.bytes <= 0)) throw new Error("Each artifact needs its actual positive byte size.");
          const minDisk = parsed.reduce((sum, file) => sum + file.bytes, 0);
          if (!Number.isSafeInteger(minDisk)) throw new Error("Artifact size exceeds the supported integer range.");
          body = { kind: "artifact", manifest: { ...common, runtime, runtime_version: String(form.get("runtime_version")).trim(), min_vram_mb: Number(form.get("min_vram_mb")), min_disk_bytes: minDisk, files: parsed } };
        }
        const result = await request("/v1/admin/models/guided", session, body); setRegistered(result); onRegistered?.();
      } catch (failure) { setError(failure.message); } finally { setBusy(false); }
    }}>
      <label className="block">Integration type<ClusterSelect className="block w-full rounded border bg-surface-2 p-2" value={kind} onChange={event => { setKind(event.target.value); setWorkload("text"); setRuntime("llama.cpp"); }}><option value="endpoint">OpenAI compatible API / local framework</option><option value="artifact">GGUF / ComfyUI model artifacts</option></ClusterSelect></label>
      <div className="grid gap-4 md:grid-cols-2"><Input id="register-model-id" name="model_id" label="Model alias" required pattern="[A-Za-z0-9_.-]+" hint="The public name becomes cluster/alias@version." /><Input id="register-model-version" name="version" label="Immutable version" required pattern="[A-Za-z0-9_.-]+" /></div>
      <label className="block">Workload<ClusterSelect className="block w-full rounded border bg-surface-2 p-2" value={workload} onChange={event => setWorkload(event.target.value)}>{(kind === "endpoint" ? ["text", "embedding", "image", "video", "audio"] : runtime === "llama.cpp" ? ["text", "embedding"] : ["image", "video"]).map(value => <option key={value}>{value}</option>)}</ClusterSelect></label>
      {kind === "endpoint" ? <>
        <Input id="register-base-url" label="Inference API base URL (as seen by the worker)" name="base_url" type="url" required hint="Include /v1 if your inference server requires it. Loopback URLs run on each target worker." />
        <Input id="register-upstream" label="Exact upstream model ID" name="upstream_model" required hint="Use the exact identifier returned by that API; no automatic replacement." />
        <Input id="register-credential-file" label="Credential file on each worker" name="credential_file" defaultValue="config/inference.token" required hint="A protected local file path, not the API key. Keep credentials on workers." />
        <Input id="register-response-models" label="Allowed response model IDs (comma separated, optional)" name="response_models" hint="Blank requires the upstream model ID exactly." />
        {workload === "text" && <label className="flex gap-2"><input name="streaming" type="checkbox" defaultChecked />The API supports chat SSE streaming</label>}
        {["image", "audio"].includes(workload) && <label className="flex gap-2"><input name="declared" type="checkbox" />This exact model is configured locally but is absent from /models (generation will still be validated)</label>}
        {["image", "video", "audio"].includes(workload) && <Input id="register-artifact-origins" label="Allowed output download origins (optional, comma separated)" name="artifact_origins" hint="Exact HTTPS origins only. Required if generated files are returned from another host." />}
      </> : <>
        <label className="block">Runtime<ClusterSelect className="block w-full rounded border bg-surface-2 p-2" value={runtime} onChange={event => { setRuntime(event.target.value); setWorkload(event.target.value === "llama.cpp" ? "text" : "image"); }}><option value="llama.cpp">llama.cpp (GGUF)</option><option value="comfyui">ComfyUI</option></ClusterSelect></label>
        <div className="grid gap-4 md:grid-cols-2"><Input id="register-runtime-version" label="Pinned runtime version" name="runtime_version" required /><Input id="register-vram" label="Minimum VRAM (MiB)" name="min_vram_mb" type="number" min="1" required /></div>
        <p className="text-sm">Enter actual artifact metadata. Disk reservation is the sum of byte sizes. Approved repositories: {config.data?.repository_bases?.join(", ") || "none configured"}.</p>
        {files.map((file, index) => <fieldset key={index} className="grid gap-3 rounded border border-border p-3 md:grid-cols-2"><legend>Artifact {index + 1}</legend>{[["path", "Relative model file path"], ["bytes", "Actual byte size"], ["sha256", "SHA-256"], ["source_id", "Repository source ID"]].map(([key, label]) => <Input key={key} id={`artifact-${index}-${key}`} label={label} value={file[key]} type={key === "bytes" ? "number" : "text"} min={key === "bytes" ? "1" : undefined} required onChange={event => changeFile(index, key, event.target.value)} />)}{files.length > 1 && <Button type="button" variant="outline" onClick={() => setFiles(files.filter((_, n) => n !== index))}>Remove artifact</Button>}</fieldset>)}
        <Button type="button" variant="outline" disabled={files.length >= 128} onClick={() => setFiles([...files, { path: "", bytes: "", sha256: "", source_id: "" }])}>Add artifact</Button>
      </>}
      <Button type="submit" disabled={busy || !allowed || !config.data?.signing_ready}>{busy ? "Signing…" : "Validate, sign and register"}</Button>
      {error && <p role="alert">{error}</p>}
    </form>
    {registered && <div className="mt-4 space-y-3" role="status"><p>Registered cluster/{registered.model_id}@{registered.version}.</p>{registered.worker_endpoint_profile && <><p>Download the generated profile, add it to <code>openai_compatible</code> in each worker’s <code>config/worker.json</code>, create the protected credential file locally, then restart the worker. Only a worker that validates the exact profile and endpoint can advertise it as available.</p><Button onClick={() => downloadProfile(registered.worker_endpoint_profile)}>Download worker endpoint profile</Button></>}<details><summary>Registration details</summary><JsonView value={registered} /></details></div>}
  </Card>;
}
