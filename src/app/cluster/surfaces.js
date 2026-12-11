"use client";

import ClusterSelect from "./ClusterSelect";

import { useEffect, useId, useReducer, useState } from "react";
import Link from "next/link";
import { useSearchParams } from "next/navigation";
import { Button, Card, Input } from "@/shared/components";
import { Action, JsonView, Resource, request, useResource, useSession, formatBytes, formatDate, readableStatus } from "./client";
import { readJobEvents, reduceJobEvent } from "./events.mjs";
import AccountSecurity from "./AccountSecurity";
import StoredPackages from "./StoredPackages";
import DeploymentWorkspace from "./DeploymentWorkspace";
import ModelRegistration, { availabilityText, ModelProvenance } from "./ModelRegistration";
import { hasSensitiveActionAllowance, isPasswordMode, useSecurityTime } from "./securityPolicy";
import { isClusterDemo } from "./demoData.mjs";

const quotaLabels = { rpm: "Requests per minute", tpm: "Tokens per minute", daily_jobs: "Jobs per day", max_concurrent: "Concurrent jobs", daily_media_bytes: "Media bytes per day", max_context_tokens: "Context tokens per request", max_output_tokens: "Output tokens per request" };
const quotas = Object.keys(quotaLabels);

function Form({ title, children, onSubmit, submit = "Save", disabled = false }) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [message, setMessage] = useState("");
  return <Card title={title}><form className="space-y-4" onSubmit={async (event) => {
    event.preventDefault(); if (disabled || busy) return; setBusy(true); setError(""); setMessage("");
    try { const value = await onSubmit(new FormData(event.currentTarget)); setMessage(value || "Saved."); }
    catch (failure) { setError(failure.message); }
    finally { setBusy(false); }
  }}>{children}<Button type="submit" disabled={disabled || busy}>{busy ? "Working…" : submit}</Button>{error && <p role="alert">{error}</p>}{message && <p role="status">{message}</p>}</form></Card>;
}

function Field({ label, name, type = "text", required = false, defaultValue, hint, ...props }) {
  return <Input label={label} name={name} id={`cluster-${name}`} type={type} required={required} defaultValue={defaultValue} hint={hint} {...props} />;
}

function JsonField({ label, name, initial = "{}", rows = 6 }) {
  return <label className="block space-y-1"><span>{label}</span><textarea className="w-full rounded border border-border bg-surface-2 p-3 font-mono text-xs" name={name} rows={rows} defaultValue={initial} required /></label>;
}

function jsonForm(form, name) {
  try { return JSON.parse(String(form.get(name))); }
  catch { throw new Error(`${name} must contain valid JSON.`); }
}

function Notice({ children }) { return <p role="status" className="text-sm text-text-muted">{children}</p>; }

export function ModelsPage() {
  const [query, setQuery] = useState("");
  const session = useSession();
  const resource = useResource("/v1/admin/models");
  const catalogue = useResource("/api/cluster/models", 5000);
  const refresh = () => { resource.refresh(); catalogue.refresh(); };
  return <><h1 className="text-3xl font-semibold">Models and integrations</h1>
    <p>Each cluster alias names an immutable signed version. Worker verification, current capacity, and media storage determine whether it can accept a job.</p>
    <nav aria-label="Model tasks" className="flex flex-wrap gap-3 text-sm"><a className="underline" href="#catalogue">Browse catalogue</a>{session.role === "admin" && <><a className="underline" href="#model-storage">Install your own model</a><a className="underline" href="#model-registration" onClick={() => { document.getElementById("model-registration").open = true; }}>Register an integration</a><a className="underline" href="#model-import" onClick={() => { document.getElementById("model-import").open = true; }}>Import signed manifest</a></>}</nav>
    {session.role === "admin" && <section id="model-storage" aria-label="Install your own model"><StoredPackages /></section>}
    {catalogue.error && <p role="alert">Live availability could not be refreshed. {catalogue.error}</p>}
    <section id="catalogue" className="space-y-4"><h2 className="text-xl font-semibold">Signed model catalogue</h2><Input id="model-search" label="Find a model" type="search" value={query} onChange={event => setQuery(event.target.value)} placeholder="Alias, version, workload or runtime" />
    <Resource resource={resource}>{({ models }) => <div className="space-y-3"><p className="text-sm text-text-muted">{models.length} signed versions · {catalogue.data?.models?.filter(model => model.available).length ?? "Checking"} available for jobs</p>{models.length ? models.filter(model => `${model.model_id} ${model.version} ${model.workload} ${model.runtime}`.toLowerCase().includes(query.toLowerCase())).map((model) => {
      const live = catalogue.data?.models?.find(entry => entry.model_id === model.model_id && entry.version === model.version);
      const provenance = live || { ...model, upstream_model: model.manifest_json?.endpoint_profile?.upstream_model, availability_reason: model.deprecated ? "deprecated" : undefined };
      const artifact = ["llama.cpp", "comfyui"].includes(model.runtime) && model.manifest_json?.files?.length > 0;
      return <Card key={`${model.model_id}@${model.version}`} title={`cluster/${model.model_id}@${model.version}`}>
        <p className="mb-3">{model.workload} · {model.deprecated ? "deprecated" : live?.available ? "available" : "unavailable"}</p>
        <p className="text-sm">{live ? availabilityText(live) : model.deprecated ? "This version is deprecated." : "Live availability has not been confirmed."}</p>
        {session.role === "admin" && !model.deprecated && artifact && <div className="mt-3 space-y-2"><Link className="inline-block rounded-lg border border-border px-4 py-2 font-medium" href={`/cluster/deployments?action=INSTALL_MODEL&model=${encodeURIComponent(`${model.model_id}@${model.version}`)}`}>Install this signed version on workers</Link><p className="text-sm">Choose target workers, approved artifact URLs, canary and batch size, then review and confirm. Installation verifies files; activate separately after the approved runtime is configured.</p><Link className="underline text-sm" href={`/cluster/deployments?action=SWITCH_MODEL&model=${encodeURIComponent(`${model.model_id}@${model.version}`)}`}>Activate an installed version</Link></div>}
        {session.role === "admin" && !model.deprecated && model.runtime === "openai-compatible" && <div className="mt-3 space-y-2"><p className="text-sm">This integration uses an API endpoint. Configure its exact profile in openai_compatible in each worker’s config/worker.json, keep credentials locally, then restart the worker. A connected worker advertises availability after validating that profile and endpoint.</p><a className="underline text-sm" href="#model-registration" onClick={() => { document.getElementById("model-registration").open = true; }}>Open endpoint integration setup</a></div>}
        <details className="mt-3"><summary className="cursor-pointer">Integration, resources and signed manifest</summary><ModelProvenance model={provenance} /><p className="mt-3 text-sm">Minimum resources: {model.min_vram_mb} MiB VRAM · {formatBytes(model.min_disk_bytes)} disk</p><p className="break-all text-xs">SHA-256 {model.manifest_sha256}</p><JsonView value={model.manifest_json} /></details>
      </Card>;
    }) : <Notice>No signed models are registered.</Notice>}{models.length > 0 && !models.some(model => `${model.model_id} ${model.version} ${model.workload} ${model.runtime}`.toLowerCase().includes(query.toLowerCase())) && <Notice>No models match your search.</Notice>}</div>}</Resource></section>
    {session.role === "admin" && <><details id="model-registration"><summary className="font-semibold text-lg">Register a model or API integration</summary><ModelRegistration onRegistered={refresh} /></details><details id="model-import"><summary className="cursor-pointer">Advanced: import an externally signed manifest</summary><Form title="Import signed manifest" submit="Verify and import" onSubmit={async (form) => {
      const result = await request("/v1/admin/models", session, { manifest: jsonForm(form, "manifest"), signature_b64: String(form.get("signature_b64")) });
      refresh(); return `Registered ${result.model_id}@${result.version}.`;
    }}><JsonField label="Manifest JSON" name="manifest" initial="" /><Field label="Ed25519 signature (base64)" name="signature_b64" required /></Form></details></>}
  </>;
}

export function DeploymentsPage() {
  return <DeploymentWorkspace />;
}

function JobMedia({ value }) {
  const items = Array.isArray(value?.media_assets) ? value.media_assets : Array.isArray(value?.result_json?.media_assets) ? value.result_json.media_assets : [];
  return items.map((item) => {
    const id = item.id;
    if (typeof id !== "string" || !/^[A-Za-z0-9._-]{1,128}$/.test(id)) return null;
    const url = `/v1/media/${encodeURIComponent(id)}`;
    return item.resource_type === "video" ? <video className="max-w-full" key={id} controls src={url} /> : <img className="max-w-full" key={id} alt="Authorized generated image" src={url} />;
  });
}

function JobTimeline({ jobId, output = "", status }) {
  const session = useSession();
  const [state, dispatch] = useReducer(reduceJobEvent, undefined, () => ({ text: "", resets: 0, cursor: "0", events: [] }));
  const [connection, setConnection] = useState("connecting");
  const [error, setError] = useState("");
  useEffect(() => {
    if (!session || !jobId) return undefined;
    if (isClusterDemo()) { setConnection("sample preview"); return undefined; }
    const controller = new AbortController();
    readJobEvents(`/v1/jobs/${encodeURIComponent(jobId)}/events`, {
      signal: controller.signal,
      onState: setConnection,
      onEvent: (event) => {
        dispatch(event);
        if (["complete", "error"].includes(event.type) || ["SUCCEEDED", "FAILED", "CANCELLED"].includes(event.data?.status)) setConnection("finished");
      },
    }).catch((failure) => { if (!controller.signal.aborted) setError(failure.message); });
    return () => controller.abort();
  }, [jobId, session]);
  const finished = ["SUCCEEDED", "FAILED", "CANCELLED"].includes(status);
  return <Card title="Resumable attempt event timeline"><p role="status">Stream {connection} · durable cursor {state.cursor} · reset events {state.resets}</p>{error && <p role="alert">{error}</p>}<p className="whitespace-pre-wrap break-words">{state.text || output || (finished ? "No text output was returned." : "Waiting for output…")}</p>{state.events.map((event) => <p key={event.id} className="text-xs">#{event.id} · {event.type} · {event.data.status || "event"}</p>)}</Card>;
}

function AttemptMeasurements({ attempts = [] }) {
  const shown = (value) => value ?? "Unavailable";
  return attempts.map((attempt) => <Card key={attempt.attempt_id} title={`Attempt ${attempt.attempt_no} · ${attempt.status}`}><p>{attempt.worker_id} · {attempt.attempt_id}</p><dl className="grid grid-cols-2 gap-2 text-sm"><dt>Master queue delay (ms)</dt><dd>{shown(attempt.queue_ms)}</dd><dt>Master observed first token (ms)</dt><dd>{shown(attempt.ttft_ms)}</dd><dt>Worker runtime load (ms)</dt><dd>{shown(attempt.worker_timing?.load_ms)}</dd><dt>Worker inference (ms)</dt><dd>{shown(attempt.worker_timing?.inference_ms)}</dd><dt>Tokens per worker inference second</dt><dd>{attempt.tps == null ? "Unavailable" : attempt.tps.toFixed(2)}</dd></dl><p className="text-xs text-text-muted">Queue and first-token delay use master-owned timestamps. Runtime durations use worker monotonic measurements; clocks are never subtracted across hosts.</p></Card>);
}

function jobFailure(job) {
  const error = job.error_json;
  if (!error) return "";
  if (typeof error.message === "string") return error.message;
  if (error.code === "deadline_exceeded" && !job.attempts?.length) return "No eligible worker accepted this exact model version before the job deadline. No inference ran. Check model availability and worker health in Models.";
  if (error.code === "deadline_exceeded") return "The job exceeded its deadline. Inspect the recorded worker attempts below.";
  return typeof error.code === "string" ? `Job failed: ${error.code}. See the recorded error in technical details.` : "The job failed. See the recorded error in technical details.";
}

function JobDetail({ id }) {
  const session = useSession();
  const resource = useResource(id ? `/v1/jobs/${encodeURIComponent(id)}` : "", 2000);
  return <Resource resource={resource}>{(job) => {
    const result = job.result_json;
    const candidate = result?.choices?.[0]?.message?.content ?? result?.text ?? result?.output_text;
    const output = typeof candidate === "string" ? candidate : "";
    const active = ["QUEUED", "RESERVED", "RUNNING", "INTERRUPTED"].includes(job.status);
    return <div className="space-y-4"><Card title={`Job · ${readableStatus(job.status)}`}><p className="text-sm text-text-muted">Created {formatDate(job.created_at)}{job.completed_at ? ` · Finished ${formatDate(job.completed_at)}` : ""}</p><p className="break-all text-xs">{job.id}</p><p>{job.workload} · {job.model_id}@{job.model_version}</p>{output && <p aria-label="Model output" className="whitespace-pre-wrap break-words rounded border border-border bg-surface-2 p-4">{output}</p>}{job.error_json && <p role="alert">{jobFailure(job)}</p>}<details><summary className="cursor-pointer">Job technical details</summary><JsonView value={{ attempts: job.attempts || [], request: job.request_json, result: result, error: job.error_json }} /></details><div className="flex flex-wrap gap-2"><Action label="Refresh job" run={async () => { resource.refresh(); }} />{active && <Action label="Cancel job" run={() => request(`/v1/jobs/${encodeURIComponent(id)}/cancel`, session, {})} onDone={resource.refresh} />}</div><JobMedia value={result || job} /></Card><AttemptMeasurements attempts={job.attempts} /><JobTimeline key={id} jobId={id} output={output} status={job.status} /></div>;
  }}</Resource>;
}

function JobsContent() {
  const search = useSearchParams();
  const id = search.get("id");
  const resource = useResource("/v1/jobs", 5000);
  return <><h1 className="text-3xl font-semibold">Job history</h1>{id ? <><Link className="underline" href="/cluster/jobs">All jobs</Link><JobDetail id={id} /></> : <Resource resource={resource}>{({ jobs }) => <div className="space-y-3">{jobs.length ? jobs.map((job) => <Card key={job.id}><Link className="font-semibold underline" href={`/cluster/jobs?id=${encodeURIComponent(job.id)}`}>{job.id}</Link><p><strong>{readableStatus(job.status)}</strong> · {job.workload} · {job.model_id}@{job.model_version}</p><p className="text-sm text-text-muted">Created {formatDate(job.created_at)}{job.completed_at ? ` · Finished ${formatDate(job.completed_at)}` : ""}</p>{job.error_json && <p role="alert" className="text-sm">{jobFailure(job)}</p>}</Card>) : <Notice>No jobs have been submitted.</Notice>}</div>}</Resource>}</>;
}

export function JobsPage() {
  return <JobsContent />;
}

export function ChatPage() {
  const session = useSession();
  const models = useResource("/api/cluster/models", 5000);
  const [workload, setWorkload] = useState("text");
  const [modelIdentity, setModelIdentity] = useState("");
  const [jobId, setJobId] = useState("");
  const available = models.data?.models?.filter((model) => model.workload === workload) || [];
  const selected = available.find((model) => `cluster/${model.model_id}@${model.version}` === modelIdentity);
  return <><h1 className="text-3xl font-semibold">Cluster chat</h1><p>Select an exact signed catalogue version. Image and video outputs are delivered only through authorized media IDs.</p><Resource resource={models}>{() => <Form title="Submit a cluster job" submit="Submit job" disabled={!selected?.available} onSubmit={async (form) => {
    if (!selected) throw new Error("Choose a model version from the signed catalogue.");
    if (!selected.available) throw new Error(availabilityText(selected));
    const text = String(form.get("prompt")).trim();
    if (!text) throw new Error("Enter a prompt.");
    const input = workload === "text" ? { messages: [{ role: "user", content: text }], max_tokens: 2048, stream: !Array.isArray(selected.capabilities) || selected.capabilities.includes("chat-stream") } : { prompt: text };
    const result = await request("/v1/jobs", session, { workload, model_id: selected.model_id, model_version: selected.version, input, deadline_seconds: 300 }, "POST", undefined, { "Idempotency-Key": crypto.randomUUID() });
    setJobId(result.id);
    return `Accepted job ${result.id}.`;
  }}>{!available.some(model => model.available) && <div className="rounded border border-border p-3 space-y-2" role="status"><p>{available.length ? `No ${workload} model is ready for a job.` : `No ${workload} models are registered.`} A worker must be connected, verify this exact model version, and have a healthy runtime with capacity.</p>{session.role !== "user" ? <p><Link className="underline" href="/cluster">Check worker connections</Link> · <Link className="underline" href="/cluster/models">Inspect models and integrations</Link></p> : <p>Ask your cluster administrator to check worker connections and model integrations.</p>}</div>}<label>Workload<ClusterSelect name="workload" className="block w-full rounded border bg-surface-2 p-2" value={workload} onChange={(event) => { setWorkload(event.target.value); setModelIdentity(""); }}><option value="text">Text</option><option value="image">Image</option><option value="video">Video</option></ClusterSelect></label><label>Model version<ClusterSelect className="block w-full rounded border bg-surface-2 p-2" required value={modelIdentity} onChange={(event) => setModelIdentity(event.target.value)}><option value="">Choose exact version</option>{available.map((model) => <option key={model.id} value={model.id} disabled={!model.available}>{model.id}{model.available ? " · available" : ` · ${availabilityText(model)}`}</option>)}</ClusterSelect></label>{selected && <ModelProvenance model={selected} />}<label className="block space-y-1"><span>{workload === "text" ? "Message" : `${workload} prompt`}</span><textarea name="prompt" className="w-full rounded border border-border bg-surface-2 p-3" rows={6} required maxLength={8000} /></label>{!selected?.available && <p className="text-sm" role="status">{selected ? availabilityText(selected) : "Choose an available model version to enable submission."}</p>}</Form>}</Resource>{jobId && <Card title="Submitted job"><Link className="underline" href={`/cluster/jobs?id=${encodeURIComponent(jobId)}`}>Open job {jobId}</Link><JobDetail id={jobId} /></Card>}</>;
}

function QuotaFields({ initial = {} }) {
  const prefix = useId();
  const [value, setValue] = useState(Object.fromEntries(quotas.map((name) => [name, initial?.[name] ?? ""])));
  return <fieldset className="grid gap-3 md:grid-cols-2"><legend>Per-user quota overrides (blank uses default)</legend>{quotas.map((name) => <Field key={name} id={`${prefix}-${name}`} label={quotaLabels[name]} name={`quota-${name}`} type="number" min="0" value={value[name]} onChange={(event) => setValue({ ...value, [name]: event.target.value })} />)}</fieldset>;
}

function quotaForm(form) {
  const result = {};
  for (const name of quotas) {
    const raw = String(form.get(`quota-${name}`) || "").trim();
    if (raw) {
      const value = Number(raw);
      if (!Number.isSafeInteger(value) || value < 0) throw new Error(`${name} must be a nonnegative integer.`);
      result[name] = value;
    }
  }
  return result;
}

export function UsersPage() {
  const session = useSession();
  const now = useSecurityTime();
  const canManage = session.role === "admin" && hasSensitiveActionAllowance(session, now);
  const [revision, setRevision] = useState(0);
  const resource = useResource(`/api/admin/users?revision=${revision}`, 5000);
  return <><h1 className="text-3xl font-semibold">Users, roles, and quotas</h1>
    <p className="text-sm">{isPasswordMode(session) ? "Password mode: administrator login is sufficient to manage accounts; authenticators are optional." : "MFA mode: add or verify an authenticator in Security before managing accounts."} {canManage ? `Sensitive-action allowance expires ${formatDate(session.sensitive_actions_expires_at)}.` : <Link className="underline" href={isPasswordMode(session) ? "/login" : "/cluster/security"}>{isPasswordMode(session) ? "Sign in again to manage accounts." : "Open Security to enable account changes."}</Link>}</p>
    <Form title="Create persisted user" submit="Create user" disabled={!canManage} onSubmit={async (form) => {
      const result = await request("/api/admin/users", session, { email: String(form.get("email")), "password": String(form.get("credential")), display_name: String(form.get("display_name")), role: String(form.get("role")), quotas: quotaForm(form) });
      setRevision((value) => value + 1); return `Created ${result.email} (${result.id}).`;
    }}><Field label="Initial user credential" name="credential" type="password" required minLength={12} maxLength={72} /><Field label="Email" name="email" type="email" required /><Field label="Display name" name="display_name" /><label>Role<ClusterSelect name="role" className="block w-full rounded border bg-surface-2 p-2"><option>user</option><option>operator</option><option>admin</option></ClusterSelect></label><QuotaFields /></Form>
    <Resource resource={resource}>{({ users }) => <div className="space-y-4">{users.map((user) => <UserCard key={user.id} user={user} session={session} disabled={!canManage} refresh={() => setRevision((value) => value + 1)} />)}</div>}</Resource>
  </>;
}

function UserCard({ user, session, refresh, disabled }) {
  const [role, setRole] = useState(user.roles?.[0] || "user");
  const update = (body, method = "PATCH") => request(`/api/admin/users/${encodeURIComponent(user.id)}`, session, body, method);
  return <Card title={`${user.display_name || user.email} · ${user.status}`}><p>{user.email} · {user.id} · MFA {user.mfa_enabled ? "enabled" : "not enrolled"} · {user.roles?.join(", ")}</p><div className="flex flex-wrap gap-2 items-center"><ClusterSelect aria-label={`Role for ${user.email}`} value={role} disabled={disabled} onChange={(event) => setRole(event.target.value)} className="rounded border bg-surface-2 p-2"><option>user</option><option>operator</option><option>admin</option></ClusterSelect><Action label="Update role and revoke sessions" disabled={disabled} run={() => update({ role })} onDone={refresh} /><Action label="Disable user and revoke sessions" disabled={disabled} run={() => update({}, "DELETE")} onDone={refresh} /></div><Form title={`Quota overrides for ${user.email}`} submit={`Save quotas for ${user.email}`} disabled={disabled} onSubmit={async (form) => { await request(`/api/admin/users/${encodeURIComponent(user.id)}`, session, { quotas: quotaForm(form) }, "PATCH"); refresh(); return "Quotas updated; existing sessions revoked."; }}><QuotaFields initial={user.quotas} /></Form></Card>;
}

export function SecurityPage() {
  return <AccountSecurity />;
}

export function AuditPage() {
  const resource = useResource("/api/cluster/admin/audit", 10000);
  return <><h1 className="text-3xl font-semibold">Security audit</h1><Resource resource={resource}>{({ events }) => <div className="space-y-3">{events.length ? events.map((event, index) => <Card key={event.id || `${event.created_at}-${index}`}><p className="font-medium">{readableStatus(event.action || event.event_type || event.event || "Audit event")} · {readableStatus(event.outcome || event.status || "Recorded")}</p><p className="text-sm text-text-muted">{formatDate(event.created_at)}{event.target ? ` · ${typeof event.target === "string" ? event.target : JSON.stringify(event.target)}` : ""}</p><details><summary>Actor and technical details</summary><JsonView value={event} /></details></Card>) : <Notice>No audit events.</Notice>}</div>}</Resource></>;
}
