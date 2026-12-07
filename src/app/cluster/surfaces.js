"use client";

import { useEffect, useId, useMemo, useReducer, useState } from "react";
import Link from "next/link";
import { useSearchParams } from "next/navigation";
import { Button, Card, Input } from "@/shared/components";
import { Action, JsonView, Resource, request, useResource, useSession } from "./client";
import { readJobEvents, reduceJobEvent } from "./events.mjs";

const quotas = ["rpm", "tpm", "daily_jobs", "max_concurrent", "daily_media_bytes", "max_context_tokens", "max_output_tokens"];

function Form({ title, children, onSubmit, submit = "Save" }) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [message, setMessage] = useState("");
  return <Card title={title}><form className="space-y-4" onSubmit={async (event) => {
    event.preventDefault(); setBusy(true); setError(""); setMessage("");
    try { const value = await onSubmit(new FormData(event.currentTarget)); setMessage(value || "Saved."); }
    catch (failure) { setError(failure.message); }
    finally { setBusy(false); }
  }}>{children}<Button type="submit" disabled={busy}>{busy ? "Working…" : submit}</Button>{error && <p role="alert">{error}</p>}{message && <p role="status">{message}</p>}</form></Card>;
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
  const session = useSession();
  const resource = useResource("/v1/admin/models");
  return <><h1 className="text-3xl font-semibold">Signed model catalogue</h1><Resource resource={resource}>{({ models }) => <div className="space-y-4">{models.length ? models.map((model) => <Card key={`${model.model_id}@${model.version}`} title={`cluster/${model.model_id}@${model.version}`}><p>{model.workload} · {model.runtime} {model.runtime_version} · {model.min_vram_mb} MiB VRAM · {model.min_disk_bytes} bytes disk</p><p className="break-all text-xs">SHA-256 {model.manifest_sha256}</p><JsonView value={model.manifest_json} /></Card>) : <Notice>No signed models are registered.</Notice>}</div>}</Resource>{session.role === "admin" && <Form title="Register a signed manifest" submit="Register manifest" onSubmit={async (form) => {
    const result = await request("/v1/admin/models", session, { manifest: jsonForm(form, "manifest"), signature_b64: String(form.get("signature_b64")) });
    resource.refresh();
    return `Registered ${result.model_id}@${result.version}.`;
  }}><JsonField label="Manifest JSON" name="manifest" initial={'{"model_id":"model-id","version":"1.0.0","workload":"text","runtime":"llama.cpp","runtime_version":"1.0.0","min_vram_mb":1,"min_disk_bytes":1,"files":[{"path":"model.gguf","bytes":1,"sha256":"0000000000000000000000000000000000000000000000000000000000000000","source_id":"source-id"}]}'} /><Field label="Ed25519 signature (base64)" name="signature_b64" required /></Form>}</>;
}

function ConfirmedOperation({ session, requestBody, onCreated, submitLabel = "Request fresh MFA confirmation and deploy" }) {
  const [review, setReview] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [result, setResult] = useState(null);
  useEffect(() => { setReview(false); setError(""); setResult(null); }, [requestBody]);
  const confirm = async () => {
    setBusy(true); setError("");
    try {
      const grant = await request("/v1/admin/operations/confirm", session, requestBody);
      const created = await request("/v1/admin/deployments", session, { ...requestBody, confirmation: grant.confirmation });
      setResult(created); onCreated?.();
    } catch (failure) { setError(failure.message); }
    finally { setBusy(false); }
  };
  return <div className="space-y-3 border-t border-border pt-4"><h3 className="font-semibold">Review exact operation</h3><JsonView value={requestBody} /><label className="flex gap-2 items-start"><input type="checkbox" checked={review} onChange={(event) => setReview(event.target.checked)} />I reviewed the complete target, model, action, and rollout request.</label><Button disabled={!review || busy} onClick={confirm}>{busy ? "Confirming…" : submitLabel}</Button>{error && <p role="alert">{error}</p>}{result && <p role="status">Deployment {result.id}: {result.status}</p>}</div>;
}

function DeploymentControls({ deployment, session, refresh }) {
  const act = async (action) => {
    const grant = await request(`/v1/admin/deployments/${encodeURIComponent(deployment.id)}/${action}/confirm`, session, {});
    await request(`/v1/admin/deployments/${encodeURIComponent(deployment.id)}/${action}`, session, { confirmation: grant.confirmation });
  };
  return <div className="flex flex-wrap gap-2"><Action label="Cancel with MFA confirmation" run={() => act("cancel")} onDone={refresh} /><Action label="Resume with MFA confirmation" run={() => act("resume")} onDone={refresh} /></div>;
}

function DeploymentWizard() {
  const search = useSearchParams();
  const session = useSession();
  const workersResource = useResource("/v1/admin/workers");
  const modelsResource = useResource("/v1/admin/models");
  const releaseResource = useResource(session.role === "admin" ? "/v1/admin/worker-release" : "");
  const [revision, setRevision] = useState(0);
  const deployments = useResource(`/v1/admin/deployments?revision=${revision}`, 5000);
  const workers = workersResource.data?.workers || [];
  const models = modelsResource.data?.models || [];
  const release = releaseResource.data;
  const [manifest, setManifest] = useState("");
  const [action, setAction] = useState("INSTALL_MODEL");
  const [target, setTarget] = useState("worker");
  const [selectedWorker, setSelectedWorker] = useState(search.get("worker") || "");
  const [selectedCanary, setSelectedCanary] = useState("");
  const [selectedGroup, setSelectedGroup] = useState("");
  const groups = Array.from(new Set(workers.map((worker) => worker.lan_group_id).filter(Boolean)));
  const selectedModel = models.find((model) => `cluster/${model.model_id}@${model.version}` === manifest);
  const needsModel = ["INSTALL_MODEL", "SWITCH_MODEL", "UNLOAD_MODEL", "DELETE_MODEL", "RESTART_MODEL"].includes(action);
  const updatesWorker = action === "UPDATE_AGENT";
  const requestBody = useMemo(() => ({
    action,
    ...(target === "all" ? { all: true } : target === "group" ? { lan_group: selectedGroup } : { workers: selectedWorker ? [...new Set([selectedWorker, ...(target === "canary" && selectedCanary ? [selectedCanary] : [])])] : [] }),
    ...(needsModel && selectedModel ? { model_id: selectedModel.model_id, version: selectedModel.version } : {}),
    ...(target === "canary" && selectedCanary ? { canary_worker_id: selectedCanary } : {}),
    batch_size: 2,
    failure_threshold: 1,
    expires_in: 3600,
  }), [action, target, selectedWorker, selectedCanary, selectedGroup, selectedModel, needsModel]);
  const getStatus = action === "GET_STATUS";
  const canConfirm = (target === "all" || target === "group" ? target !== "group" || Boolean(selectedGroup) : Boolean(selectedWorker)) && (!needsModel || Boolean(selectedModel)) && (target !== "canary" || Boolean(selectedCanary)) && (!getStatus || (target === "worker" && Boolean(selectedWorker))) && (!updatesWorker || release?.configured === true);
  return <><h1 className="text-3xl font-semibold">Deployments</h1><p>Every deployment is reviewed, bound to this exact request, and requires current administrator MFA.</p><div className="grid gap-4 md:grid-cols-2"><Resource resource={workersResource}>{({ workers: entries }) => <Card title="Worker targets">{entries.length ? entries.map((worker) => <p key={worker.id}>{worker.id} · {worker.status} · {worker.drained ? "drained" : "accepting work"}</p>) : <Notice>No worker targets are enrolled.</Notice>}</Card>}</Resource><Resource resource={modelsResource}>{({ models: entries }) => <Card title="Signed model versions">{entries.length ? entries.map((model) => <p key={`${model.model_id}@${model.version}`}>{model.model_id}@{model.version} · {model.version} · {model.workload}</p>) : <Notice>No model versions are registered.</Notice>}</Card>}</Resource></div>{session.role === "admin" && <Card title="Canary rollout wizard"><div className="grid gap-4 md:grid-cols-2"><label>Action<select className="block w-full rounded border bg-surface-2 p-2" value={action} onChange={(event) => setAction(event.target.value)}>{["INSTALL_MODEL", "SWITCH_MODEL", "UNLOAD_MODEL", "DELETE_MODEL", "RESTART_MODEL", "DRAIN", "RESUME", "RESTART_AGENT", "UPDATE_AGENT", "GET_STATUS"].map((value) => <option key={value} value={value}>{value === "UPDATE_AGENT" ? "UPDATE_AGENT · update Windows worker" : value}</option>)}</select></label><label>Target<select className="block w-full rounded border bg-surface-2 p-2" value={target} onChange={(event) => setTarget(event.target.value)}><option value="worker">One worker</option><option value="canary">Worker with canary</option><option value="group" disabled={!groups.length}>LAN group</option><option value="all">All workers</option></select></label>{target === "group" && <label>LAN group<select className="block w-full rounded border bg-surface-2 p-2" value={selectedGroup} onChange={(event) => setSelectedGroup(event.target.value)}><option value="">Choose LAN group</option>{groups.map((group) => <option key={group}>{group}</option>)}</select></label>}{target !== "all" && target !== "group" && <label>Worker<select className="block w-full rounded border bg-surface-2 p-2" value={selectedWorker} onChange={(event) => setSelectedWorker(event.target.value)}><option value="">Choose worker</option>{workers.map((worker) => <option key={worker.id}>{worker.id}</option>)}</select></label>}{target === "canary" && <label>Canary worker<select className="block w-full rounded border bg-surface-2 p-2" value={selectedCanary} onChange={(event) => setSelectedCanary(event.target.value)}><option value="">Choose canary</option>{workers.map((worker) => <option key={worker.id}>{worker.id}</option>)}</select></label>}{needsModel && <label>Exact signed model version<select className="block w-full rounded border bg-surface-2 p-2" value={manifest} onChange={(event) => setManifest(event.target.value)}><option value="">Choose model version</option>{models.map((model) => <option key={`${model.model_id}@${model.version}`} value={`cluster/${model.model_id}@${model.version}`}>cluster/{model.model_id}@{model.version} · {model.workload}</option>)}</select></label>}</div>{updatesWorker && <div className="mt-4 rounded border border-border p-3 text-sm"><p className="font-medium">Master-configured Windows release directory</p>{release?.configured ? <p className="break-all">{release.base_url}</p> : <p role="status">Worker updates are unavailable until the master has a valid WORKER_RELEASE_BASE_URL configured.</p>}</div>}{canConfirm && (getStatus ? <Action label="Get worker status" run={() => request(`/v1/admin/workers/${encodeURIComponent(selectedWorker)}/operations`, session, { action })} onDone={() => setRevision((value) => value + 1)} /> : <ConfirmedOperation session={session} requestBody={requestBody} submitLabel={updatesWorker ? "Request MFA confirmation and update selected workers" : undefined} onCreated={() => setRevision((value) => value + 1)} />)}</Card>}{session.role === "admin" && updatesWorker && !release?.configured && <p role="status">Choose another action or configure the master release directory to enable an update rollout.</p>}<Resource resource={deployments}>{({ deployments: entries }) => <div className="space-y-4"><h2 className="text-2xl">Deployment history</h2>{entries.length ? entries.map((deployment) => <Card key={deployment.id} title={`${deployment.id} · ${deployment.status}`}><Link className="underline" href={`/cluster/deployments?id=${encodeURIComponent(deployment.id)}`}>Open deployment targets</Link><JsonView value={deployment} />{session.role === "admin" && <DeploymentControls deployment={deployment} session={session} refresh={() => setRevision((value) => value + 1)} />}</Card>) : <Notice>No deployments yet.</Notice>}</div>}</Resource></>;
}

export function DeploymentsPage() {
  const search = useSearchParams();
  const id = search.get("id");
  return id ? <DeploymentDetail id={id} /> : <DeploymentWizard />;
}

function DeploymentDetail({ id }) {
  const session = useSession();
  const resource = useResource(`/v1/admin/deployments/${encodeURIComponent(id)}`, 5000);
  return <><h1 className="text-3xl font-semibold">Deployment details</h1><Link className="underline" href="/cluster/deployments">Return to deployment history</Link><Resource resource={resource}>{(deployment) => <Card title={`${deployment.id} · ${deployment.status}`}><JsonView value={deployment} />{session.role === "admin" && <DeploymentControls deployment={deployment} session={session} refresh={resource.refresh} />}</Card>}</Resource></>;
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

function JobTimeline({ jobId }) {
  const session = useSession();
  const [state, dispatch] = useReducer(reduceJobEvent, undefined, () => ({ text: "", resets: 0, cursor: "0", events: [] }));
  const [connection, setConnection] = useState("connecting");
  const [error, setError] = useState("");
  useEffect(() => {
    if (!session || !jobId) return undefined;
    const controller = new AbortController();
    readJobEvents(`/v1/jobs/${encodeURIComponent(jobId)}/events`, {
      signal: controller.signal,
      onState: setConnection,
      onEvent: (event) => dispatch(event),
    }).catch((failure) => { if (!controller.signal.aborted) setError(failure.message); });
    return () => controller.abort();
  }, [jobId, session]);
  return <Card title="Resumable attempt event timeline"><p role="status">Stream {connection} · durable cursor {state.cursor} · reset events {state.resets}</p>{error && <p role="alert">{error}</p>}<p className="whitespace-pre-wrap break-words">{state.text || "Waiting for output…"}</p>{state.events.map((event) => <p key={event.id} className="text-xs">#{event.id} · {event.type} · {event.data.status || "event"}</p>)}</Card>;
}

function AttemptMeasurements({ attempts = [] }) {
  const shown = (value) => value ?? "Unavailable";
  return attempts.map((attempt) => <Card key={attempt.attempt_id} title={`Attempt ${attempt.attempt_no} · ${attempt.status}`}><p>{attempt.worker_id} · {attempt.attempt_id}</p><dl className="grid grid-cols-2 gap-2 text-sm"><dt>Master queue delay (ms)</dt><dd>{shown(attempt.queue_ms)}</dd><dt>Master observed first token (ms)</dt><dd>{shown(attempt.ttft_ms)}</dd><dt>Worker runtime load (ms)</dt><dd>{shown(attempt.worker_timing?.load_ms)}</dd><dt>Worker inference (ms)</dt><dd>{shown(attempt.worker_timing?.inference_ms)}</dd><dt>Tokens per worker inference second</dt><dd>{attempt.tps == null ? "Unavailable" : attempt.tps.toFixed(2)}</dd></dl><p className="text-xs text-text-muted">Queue and first-token delay use master-owned timestamps. Runtime durations use worker monotonic measurements; clocks are never subtracted across hosts.</p></Card>);
}

function JobDetail({ id }) {
  const session = useSession();
  const resource = useResource(id ? `/v1/jobs/${encodeURIComponent(id)}` : "", 2000);
  return <Resource resource={resource}>{(job) => <div className="space-y-4"><Card title={`Job ${job.id} · ${job.status}`}><p>{job.workload} · {job.model_id}@{job.model_version}</p><JsonView value={job.attempts || []} /><JsonView value={job.result_json || job.request_json} /><div className="flex flex-wrap gap-2"><Action label="Refresh job" run={async () => { resource.refresh(); }} /><Action label="Cancel job" run={() => request(`/v1/jobs/${encodeURIComponent(id)}/cancel`, session, {})} onDone={resource.refresh} /></div><JobMedia value={job.result_json || job} /></Card><AttemptMeasurements attempts={job.attempts} /><JobTimeline key={id} jobId={id} /></div>}</Resource>;
}

function JobsContent() {
  const search = useSearchParams();
  const id = search.get("id");
  const resource = useResource("/v1/jobs", 5000);
  return <><h1 className="text-3xl font-semibold">Jobs and measured attempts</h1>{id ? <JobDetail id={id} /> : <Resource resource={resource}>{({ jobs }) => <div className="space-y-3">{jobs.length ? jobs.map((job) => <Card key={job.id}><Link className="font-semibold underline" href={`/cluster/jobs?id=${encodeURIComponent(job.id)}`}>{job.id}</Link><p>{job.status} · {job.workload} · {job.model_id}@{job.model_version}</p></Card>) : <Notice>No jobs have been submitted.</Notice>}</div>}</Resource>}</>;
}

export function JobsPage() {
  return <JobsContent />;
}

export function ChatPage() {
  const session = useSession();
  const models = useResource("/api/cluster/models");
  const [workload, setWorkload] = useState("text");
  const [modelIdentity, setModelIdentity] = useState("");
  const [jobId, setJobId] = useState("");
  const available = models.data?.models?.filter((model) => model.workload === workload) || [];
  const selected = available.find((model) => `cluster/${model.model_id}@${model.version}` === modelIdentity);
  return <><h1 className="text-3xl font-semibold">Cluster chat</h1><p>Select an exact signed catalogue version. Image and video outputs are delivered only through authorized media IDs.</p><Resource resource={models}>{() => <Form title="Submit a cluster job" submit="Submit job" onSubmit={async (form) => {
    if (!selected) throw new Error("Choose a model version from the signed catalogue.");
    const text = String(form.get("prompt")).trim();
    if (!text) throw new Error("Enter a prompt.");
    const input = workload === "text" ? { messages: [{ role: "user", content: text }], max_tokens: 2048 } : { prompt: text };
    const result = await request("/v1/jobs", session, { workload, model_id: selected.model_id, model_version: selected.version, input, deadline_seconds: 300 }, "POST", undefined, { "Idempotency-Key": crypto.randomUUID() });
    setJobId(result.id);
    return `Accepted job ${result.id}.`;
  }}><label>Workload<select name="workload" className="block w-full rounded border bg-surface-2 p-2" value={workload} onChange={(event) => { setWorkload(event.target.value); setModelIdentity(""); }}><option value="text">Text</option><option value="image">Image</option><option value="video">Video</option></select></label><label>Catalogue selector<select className="block w-full rounded border bg-surface-2 p-2" required value={modelIdentity} onChange={(event) => setModelIdentity(event.target.value)}><option value="">Choose exact version</option>{available.map((model) => <option key={model.id} value={model.id}>{model.id}{model.available ? " · available" : " · currently unavailable"}</option>)}</select></label><label className="block space-y-1"><span>{workload === "text" ? "Message" : `${workload} prompt`}</span><textarea name="prompt" className="w-full rounded border border-border bg-surface-2 p-3" rows={6} required maxLength={8000} /></label></Form>}</Resource>{jobId && <Card title="Submitted job"><Link className="underline" href={`/cluster/jobs?id=${encodeURIComponent(jobId)}`}>Open job {jobId}</Link><JobDetail id={jobId} /></Card>}</>;
}

function QuotaFields({ initial = {} }) {
  const prefix = useId();
  const [value, setValue] = useState(Object.fromEntries(quotas.map((name) => [name, initial?.[name] ?? ""])));
  return <fieldset className="grid gap-3 md:grid-cols-2"><legend>Per-user quota overrides (blank uses default)</legend>{quotas.map((name) => <Field key={name} id={`${prefix}-${name}`} label={name} name={`quota-${name}`} type="number" min="0" value={value[name]} onChange={(event) => setValue({ ...value, [name]: event.target.value })} />)}</fieldset>;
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
  const [revision, setRevision] = useState(0);
  const resource = useResource(`/api/admin/users?revision=${revision}`, 5000);
  return <><h1 className="text-3xl font-semibold">Users, roles, and quotas</h1><Form title="Create persisted user" submit="Create user" onSubmit={async (form) => {
    const result = await request("/api/admin/users", session, { email: String(form.get("email")), "password": String(form.get("credential")), display_name: String(form.get("display_name")), role: String(form.get("role")), quotas: quotaForm(form) });
    setRevision((value) => value + 1); return `Created ${result.email} (${result.id}).`;
  }}><Field label="Initial user credential" name="credential" type="password" required minLength={12} maxLength={72} /><Field label="Email" name="email" type="email" required /><Field label="Display name" name="display_name" /><label>Role<select name="role" className="block w-full rounded border bg-surface-2 p-2"><option>user</option><option>operator</option><option>admin</option></select></label><QuotaFields /></Form><Resource resource={resource}>{({ users }) => <div className="space-y-4">{users.map((user) => <UserCard key={user.id} user={user} session={session} refresh={() => setRevision((value) => value + 1)} />)}</div>}</Resource></>;
}

function UserCard({ user, session, refresh }) {
  const [role, setRole] = useState(user.roles?.[0] || "user");
  const update = (body, method = "PATCH") => request(`/api/admin/users/${encodeURIComponent(user.id)}`, session, body, method);
  return <Card title={`${user.display_name || user.email} · ${user.status}`}><p>{user.email} · {user.id} · MFA {user.mfa_enabled ? "enabled" : "not enrolled"} · {user.roles?.join(", ")}</p><div className="flex flex-wrap gap-2 items-center"><select aria-label={`Role for ${user.email}`} value={role} onChange={(event) => setRole(event.target.value)} className="rounded border bg-surface-2 p-2"><option>user</option><option>operator</option><option>admin</option></select><Action label="Update role and revoke sessions" run={() => update({ role })} onDone={refresh} /><Action label="Disable user and revoke sessions" run={() => update({}, "DELETE")} onDone={refresh} /></div><Form title={`Quota overrides for ${user.email}`} submit={`Save quotas for ${user.email}`} onSubmit={async (form) => { await request(`/api/admin/users/${encodeURIComponent(user.id)}`, session, { quotas: quotaForm(form) }, "PATCH"); refresh(); return "Quotas updated; existing sessions revoked."; }}><QuotaFields initial={user.quotas} /></Form></Card>;
}

export function SecurityPage() {
  const session = useSession();
  const [secret, setSecret] = useState("");
  const [mfaState, setMfaState] = useState("");
  return <><h1 className="text-3xl font-semibold">Account security and MFA</h1><Card title="Persisted session"><p>{session.id} · {session.role} · MFA {session.mfa_enabled ? "enabled" : "not enrolled"}</p><p>Fresh verification time: {session.mfa_verified_at || "Not verified"}</p></Card><Form title="Enroll or rotate authenticator" submit="Create enrollment secret" onSubmit={async () => {
    const response = await request("/api/cluster/auth/mfa/enroll", session, {});
    setSecret(response.secret); setMfaState("Enter this secret into your authenticator, then submit its current six-digit code below."); return "Enrollment secret created.";
  }}><p>Replacing an enabled authenticator requires a current fresh verification. Store the secret in your authenticator; it is shown only here.</p></Form>{secret && <Card title="Enrollment secret"><p className="break-all font-mono" aria-label="Enrollment secret">{secret}</p><Notice>{mfaState}</Notice></Card>}<Form title="Verify current authenticator" submit="Verify MFA" onSubmit={async (form) => {
    const result = await request("/api/cluster/auth/mfa/verify", session, { code: String(form.get("code")) });
    await session.refreshSession(); return `MFA verified for ${result.expires_in} seconds.`;
  }}><Field label="Six-digit code" name="code" inputMode="numeric" pattern="[0-9]{6}" minLength={6} maxLength={6} required /></Form>{session.mfa_enabled && <Form title="Disable MFA" submit="Disable MFA and revoke all sessions" onSubmit={async () => {
    const result = await request("/api/cluster/auth/mfa/disable", session, {}); window.location.assign("/login"); return result.disabled ? "MFA disabled." : "MFA could not be disabled.";
  }}><p>Disabling requires a successful fresh verification above and signs out every active session.</p></Form>}</>;
}

export function AuditPage() {
  const resource = useResource("/api/cluster/admin/audit", 10000);
  return <><h1 className="text-3xl font-semibold">Security audit</h1><Resource resource={resource}>{({ events }) => <div className="space-y-3">{events.length ? events.map((event, index) => <Card key={event.id || `${event.created_at}-${index}`}><JsonView value={event} /></Card>) : <Notice>No audit events.</Notice>}</div>}</Resource></>;
}
