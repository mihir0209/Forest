"use client";

import ClusterSelect from "./ClusterSelect";

import { useEffect, useState } from "react";
import Link from "next/link";
import { useSearchParams } from "next/navigation";
import { Button, Card, Input } from "@/shared/components";
import { Action, JsonView, Resource, request, useResource, useSession, formatDate, readableStatus } from "./client";
import { hasSensitiveActionAllowance, isPasswordMode, useSecurityTime } from "./securityPolicy";

const actions = ["EXECUTE_COMMAND", "INSTALL_MODEL", "SWITCH_MODEL", "UNLOAD_MODEL", "DELETE_MODEL", "RESTART_MODEL", "DRAIN", "RESUME", "RESTART_AGENT", "UPDATE_AGENT", "GET_STATUS"];
const names = { EXECUTE_COMMAND: "Run approved command", FETCH_PACKAGE: "Download stored model", SYNC_PACKAGE: "Sync stored model over LAN", INSTALL_MODEL: "Install model", SWITCH_MODEL: "Activate model", UNLOAD_MODEL: "Unload model", DELETE_MODEL: "Delete model", RESTART_MODEL: "Restart model", DRAIN: "Drain worker", RESUME: "Resume worker", RESTART_AGENT: "Restart worker connection", UPDATE_AGENT: "Update worker binary", GET_STATUS: "Get worker status" };

function Controls({ deployment, refresh }) {
  const session = useSession();
  const now = useSecurityTime();
  const allowed = hasSensitiveActionAllowance(session, now);
  if (session.role !== "admin" || ["SUCCEEDED", "CANCELLED", "EXPIRED"].includes(deployment.status)) return null;
  const act = async action => {
    const path = `/v1/admin/deployments/${encodeURIComponent(deployment.id)}/${action}`;
    const grant = await request(`${path}/confirm`, session, {});
    await request(path, session, { confirmation: grant.confirmation });
  };
  return <div className="mt-4 space-y-3">{!allowed && <p className="text-sm">{isPasswordMode(session) ? "Sign in again before changing this deployment." : <>Verify an authenticator in <Link className="underline" href="/cluster/security">Security</Link> before changing this deployment.</>}</p>}<div className="flex flex-wrap gap-3"><Action label="Confirm and cancel deployment" disabled={!allowed} run={() => act("cancel")} onDone={refresh} />{deployment.status === "PAUSED" && <Action label="Confirm and resume deployment" disabled={!allowed} run={() => act("resume")} onDone={refresh} />}</div></div>;
}

function TargetResult({ target }) {
  const result = target.result;
  const receipt = result?.receipt;
  return <Card title={`${target.worker_id} · ${target.status}`}>
    {target.error_message && <p role="alert">{target.error_message}</p>}
    {receipt ? <div className="space-y-3">
      <p>{receipt.recipe.name}@{receipt.recipe.revision}</p>
      <p className="break-all">Stored at {receipt.resolved_path}</p>
      <p>{receipt.source_worker_id ? `Synced directly from ${receipt.source_worker_id}` : "Downloaded from the saved provider recipe"} · {receipt.transferred_bytes.toLocaleString()} transferred bytes · {receipt.recipe.files.length} verified files</p>
      <p className="text-sm">Storage alias {receipt.storage_root} · verified {receipt.verified_at}</p>
      <Link className="underline" href="/cluster/models">Open stored models and saved recipes</Link>
    </div> : result?.outcome === "interrupted_unknown" ? <p role="alert">The connection was interrupted and the command outcome is unknown. It will not be retried automatically; check this machine before running it again.</p> : result?.profile_id ? <div className="space-y-3">
      <p>{result.profile_id} · exit {result.exit_code ?? "unavailable"} · {result.duration_ms} ms{result.timed_out ? " · timed out" : ""}</p>
      <p className="text-sm">{result.trust_grant === "worker-user-remote-execution" ? "Worker account command execution" : "Fixed local command"} · {result.started_at}</p>
      <div><h3 className="font-medium">Standard output{result.stdout_truncated ? " (truncated)" : ""}</h3><pre className="max-h-80 overflow-auto whitespace-pre-wrap break-words rounded bg-surface-2 p-3 text-sm">{result.stdout || "No output"}</pre></div>
      <div><h3 className="font-medium">Standard error{result.stderr_truncated ? " (truncated)" : ""}</h3><pre className="max-h-80 overflow-auto whitespace-pre-wrap break-words rounded bg-surface-2 p-3 text-sm">{result.stderr || "No errors"}</pre></div>
    </div> : result ? <JsonView value={result} /> : <p>{target.total_bytes > 0 ? `${target.bytes_downloaded.toLocaleString()} / ${target.total_bytes.toLocaleString()} bytes` : "Awaiting worker operation result."}</p>}
    <details className="mt-3"><summary>Target technical details</summary><JsonView value={target} /></details>
  </Card>;
}

export default function DeploymentWorkspace() {
  const session = useSession();
  const now = useSecurityTime();
  const allowed = hasSensitiveActionAllowance(session, now);
  const passwordMode = isPasswordMode(session);
  const search = useSearchParams();
  const id = search.get("id");
  const workersResource = useResource("/v1/admin/workers", 5000);
  const modelsResource = useResource("/v1/admin/models");
  const release = useResource(session.role === "admin" ? "/v1/admin/worker-release" : "");
  const history = useResource("/v1/admin/deployments", 5000);
  const detail = useResource(id ? `/v1/admin/deployments/${encodeURIComponent(id)}` : "", 2000);
  const [action, setAction] = useState(actions.includes(search.get("action")) ? search.get("action") : "EXECUTE_COMMAND");
  const [selectedIds, setSelectedIds] = useState(search.get("worker") ? [search.get("worker")] : []);
  const [modelId, setModelId] = useState(search.get("model") || "");
  const [profileId, setProfileId] = useState("");
  const [parameters, setParameters] = useState("");
  const [canary, setCanary] = useState("");
  const [batch, setBatch] = useState(2);
  const [sources, setSources] = useState({});
  const [approved, setApproved] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [created, setCreated] = useState(null);
  const [expiresAt, setExpiresAt] = useState(() => Math.floor(Date.now() / 1000) + 3600);
  const requestedAction = search.get("action");
  const requestedModel = search.get("model");
  useEffect(() => {
    setAction(actions.includes(requestedAction) ? requestedAction : "EXECUTE_COMMAND");
    setModelId(requestedModel || ""); setSources({});
    setExpiresAt(Math.floor(Date.now() / 1000) + 3600);
  }, [requestedAction, requestedModel]);
  const workers = workersResource.data?.workers || [];
  const selected = workers.filter(worker => selectedIds.includes(worker.id));
  const models = modelsResource.data?.models || [];
  const model = models.find(entry => `${entry.model_id}@${entry.version}` === modelId);
  const needsModel = ["INSTALL_MODEL", "SWITCH_MODEL", "UNLOAD_MODEL", "DELETE_MODEL", "RESTART_MODEL"].includes(action);
  const command = action === "EXECUTE_COMMAND";
  const profiles = selected.length ? (selected[0].capabilities_json?.command_profiles || []).filter(profile => selected.every(worker => (worker.capabilities_json?.command_profiles || []).some(entry => entry.id === profile.id && entry.parameter_mode === profile.parameter_mode))) : [];
  const profile = profiles.find(entry => entry.id === profileId);
  const fileSources = action === "INSTALL_MODEL" ? [...new Set((model?.manifest_json?.files || []).map(file => file.source_id))] : [];
  const requestBody = {
    action, workers: selectedIds,
    ...(needsModel && model ? { model_id: model.model_id, version: model.version } : {}),
    ...(command && profile ? { command: { profile_id: profile.id, arguments: profile.parameter_mode === "remote_args" ? parameters.split("\n").filter(Boolean) : [], ...(profile.parameter_mode === "shell_command" ? { shell_command: parameters } : {}) } } : {}),
    ...(canary && selectedIds.includes(canary) ? { canary_worker_id: canary } : {}),
    ...(fileSources.length ? { sources: Object.fromEntries(fileSources.map(source => [source, { url: sources[source] || "", expires_at: expiresAt }])) } : {}),
    batch_size: batch, failure_threshold: 1, expires_in: 3600,
  };
  const fingerprint = JSON.stringify(requestBody);
  const inventoryStamp = JSON.stringify(selected.map(worker => [worker.id, worker.active_session_id, worker.capabilities_json?.command_profiles]));
  useEffect(() => { setApproved(false); setError(""); setCreated(null); }, [fingerprint, inventoryStamp, session.id, session.security_mode, session.sensitive_actions_expires_at, allowed]);
  useEffect(() => { setProfileId(""); setParameters(""); }, [action]);
  const valid = selectedIds.length > 0 && selected.length === selectedIds.length && (!needsModel || Boolean(model)) && (!command || Boolean(profile) && (profile.parameter_mode === "fixed" || parameters.trim()) && selected.every(worker => worker.status === "online" && worker.capabilities_json?.command_profiles_session === worker.active_session_id)) && (action !== "UPDATE_AGENT" || release.data?.configured) && fileSources.every(source => /^https:\/\//.test(sources[source] || ""));
  const blockers = [
    workersResource.error && "Refresh worker information successfully before submitting an operation.",
    !selectedIds.length && "Select at least one target worker.",
    selected.length !== selectedIds.length && "A selected worker is no longer in the fleet. Update your selection.",
    needsModel && !model && "Choose a signed model version.",
    command && selected.some(worker => worker.status !== "online") && "Commands require every selected worker to be connected. Reconnect offline workers or remove them from this selection.",
    command && selected.length > 0 && !profile && "Choose a command profile approved on every selected worker.",
    command && profile && profile.parameter_mode !== "fixed" && !parameters.trim() && "Enter the input required by the approved command profile.",
    command && selected.some(worker => worker.capabilities_json?.command_profiles_session !== worker.active_session_id) && "Command profiles must be reported by each worker’s current connection. Wait for reconnection and registration.",
    action === "UPDATE_AGENT" && !release.data?.configured && "Configure the signed worker release on the master first.",
    !fileSources.every(source => /^https:\/\//.test(sources[source] || "")) && "Provide an approved HTTPS artifact URL for every source.",
    action !== "GET_STATUS" && !allowed && (passwordMode ? "Sign in again to restore this session’s sensitive-action allowance." : "Add or verify an authenticator in Security before sensitive actions."),
    !approved && "Review the operation and check the approval box before submitting.",
  ].filter(Boolean);
  const toggle = worker => setSelectedIds(current => current.includes(worker) ? current.filter(value => value !== worker) : [...current, worker].sort());

  if (id) return <><h1 className="text-3xl font-semibold">Deployment results</h1><Link className="underline" href="/cluster/deployments">Return to deployments</Link><Resource resource={detail}>{deployment => <div className="space-y-4"><Card title={`${names[deployment.action] || deployment.action} · ${readableStatus(deployment.status)}`}><p className="break-all">{deployment.id}</p><p>Canary: {deployment.canary_worker_id} · batch size {deployment.batch_size}</p><Controls deployment={deployment} refresh={detail.refresh} /><details><summary>Deployment technical details</summary><JsonView value={deployment} /></details></Card>{deployment.targets?.map(target => <TargetResult key={target.worker_id} target={target} />)}</div>}</Resource></>;

  return <><h1 className="text-3xl font-semibold">Deployments and worker commands</h1><p>Choose actual workers and an approved operation. Commands run as the account that runs each worker, under its locally approved profile and limits.</p><nav aria-label="Operation sections" className="flex gap-4 text-sm"><a className="underline" href="#operation-form">New operation</a><a className="underline" href="#operation-history">View history</a></nav>
    {session.role === "admin" && <Card title="Run an operation"><div id="operation-form" className="space-y-4">
      <label className="block">1. Choose an action<ClusterSelect className="block w-full rounded border bg-surface-2 p-2" value={action} onChange={event => setAction(event.target.value)}>{actions.map(value => <option key={value} value={value}>{names[value]}</option>)}</ClusterSelect></label>
      <Resource resource={workersResource}>{() => <fieldset className="space-y-3"><legend className="font-medium">2. Select target workers</legend><div className="flex flex-wrap gap-3"><Button variant="outline" onClick={() => setSelectedIds(workers.map(worker => worker.id))}>Select all workers</Button><Button variant="outline" onClick={() => setSelectedIds([])}>Clear selection</Button></div>{workers.length ? workers.map(worker => <label key={worker.id} className="flex items-start gap-3 rounded border border-border p-3"><input type="checkbox" checked={selectedIds.includes(worker.id)} onChange={() => toggle(worker.id)} /><span><strong>{worker.id}</strong> · {worker.hostname} · {worker.status}{worker.drained ? " · drained" : ""}<span className="block text-xs">{worker.os_info} · {(worker.capabilities_json?.command_profiles || []).map(entry => entry.id).join(", ") || "No locally approved command profiles"}</span></span></label>) : <p>No workers are enrolled.</p>}</fieldset>}</Resource>
      {command && <div className="space-y-3"><label className="block">3. Choose an approved command profile<ClusterSelect className="block w-full rounded border bg-surface-2 p-2" value={profileId} onChange={event => { setProfileId(event.target.value); setParameters(""); }}><option value="">Choose a profile shared by selected workers</option>{profiles.map(entry => <option key={entry.id} value={entry.id}>{entry.id} · {entry.parameter_mode}</option>)}</ClusterSelect></label>{selected.length > 0 && !profiles.length && <p role="status">No common approved profile exists. Add command_profiles to each worker’s local config and restart it. <Link className="underline" href="/cluster">Open fleet</Link>.</p>}<label className="block">Command input<textarea aria-label="Command input" className="mt-1 w-full rounded border border-border bg-surface-2 p-3 font-mono" rows={6} value={parameters} maxLength={32768} placeholder={profile?.parameter_mode === "remote_args" ? "One approved argument per line" : "Choose a profile to enable command validation"} onChange={event => setParameters(event.target.value)} disabled={!profile || profile.parameter_mode === "fixed"} /></label>{profile && <><p className="text-sm">Mode: {profile.parameter_mode} · timeout {profile.timeout_secs}s · output limit {profile.max_output_bytes} bytes per worker. {profile.parameter_mode === "fixed" ? "The worker uses its fixed local command; no remote parameters are accepted." : "Input is accepted only by this locally approved profile."}</p><details><summary>Exact locally approved profile digests</summary><JsonView value={selected.map(worker => ({ worker: worker.id, profile: worker.capabilities_json.command_profiles.find(entry => entry.id === profileId) }))} /></details></>}</div>}
      {needsModel && <Resource resource={modelsResource}>{() => <label className="block">3. Choose a signed model version<ClusterSelect className="block w-full rounded border bg-surface-2 p-2" value={modelId} onChange={event => { setModelId(event.target.value); setSources({}); setExpiresAt(Math.floor(Date.now() / 1000) + 3600); }}><option value="">Choose exact model version</option>{models.filter(entry => !entry.deprecated).map(entry => <option key={`${entry.model_id}@${entry.version}`} value={`${entry.model_id}@${entry.version}`}>{entry.model_id}@{entry.version} · {entry.runtime}</option>)}</ClusterSelect></label>}</Resource>}
      {fileSources.map(source => <Input key={source} id={`source-${source}`} label={`Approved HTTPS artifact URL for source ${source}`} type="url" value={sources[source] || ""} onChange={event => setSources(current => ({ ...current, [source]: event.target.value }))} hint="Must belong to MODEL_REPO_BASE_URL. Use a download grant valid for the rollout duration." />)}
      {action === "UPDATE_AGENT" && <p className="break-all text-sm">{release.data?.configured ? `Signed release directory: ${release.data.base_url}` : "Configure WORKER_RELEASE_BASE_URL on the master before updating workers."}</p>}
      <div className="grid gap-4 md:grid-cols-2"><label>Canary worker<ClusterSelect className="block w-full rounded border bg-surface-2 p-2" value={selectedIds.includes(canary) ? canary : ""} onChange={event => setCanary(event.target.value)}><option value="">First selected worker</option>{selectedIds.map(worker => <option key={worker}>{worker}</option>)}</ClusterSelect></label><Input id="deployment-batch" label="Concurrent targets after canary" type="number" min="1" max="32" value={batch} onChange={event => setBatch(Math.max(1, Math.min(32, Number(event.target.value) || 1)))} /></div>
      <section className="rounded border border-border p-4 space-y-2" aria-labelledby="operation-review"><h2 id="operation-review" className="font-semibold">4. Review the operation</h2><p>{names[action]} on {selectedIds.length ? selectedIds.join(", ") : "no workers selected"}.</p>{command && <p>Profile: {profileId || "not selected"}. {profile?.parameter_mode === "fixed" ? "Uses the fixed local command." : "Uses the command input above."}</p>}{needsModel && <p>Model: {modelId || "not selected"}.</p>}<p className="text-sm">Canary: {canary && selectedIds.includes(canary) ? canary : selectedIds[0] || "not selected"} · Then up to {batch} concurrent targets · Expires after one hour.</p></section>
      <details><summary>Review exact signed request</summary><JsonView value={requestBody} /></details>
      <label className="flex gap-3"><input type="checkbox" checked={approved} onChange={event => setApproved(event.target.checked)} />I reviewed the selected workers, command or model, and rollout. Send this exact operation.</label>
      <p className="text-sm">{passwordMode ? "Password mode: login is sufficient for sensitive operations permitted by your administrator role; authenticator verification is optional." : <>MFA mode: sensitive actions require a verified authenticator in <Link className="underline" href="/cluster/security">Security</Link> for this session.</>} {allowed ? `Sensitive-action allowance expires ${formatDate(session.sensitive_actions_expires_at)}.` : ""} Profile/session changes clear this review. Exact operation confirmation is still required.</p>
      {blockers.length > 0 && <div id="operation-blockers" className="text-sm rounded border border-border p-3"><p className="font-medium">Before you can run this operation:</p><ul className="list-disc pl-5">{blockers.map(reason => <li key={reason}>{reason}</li>)}</ul>{action !== "GET_STATUS" && !allowed && <Link className="underline" href={passwordMode ? "/login" : "/cluster/security"}>{passwordMode ? "Sign in again" : "Open Security"}</Link>}</div>}
      <Button aria-describedby={blockers.length ? "operation-blockers" : undefined} disabled={!valid || !approved || busy || Boolean(workersResource.error) || (action !== "GET_STATUS" && !allowed)} onClick={async () => {
        setBusy(true); setError("");
        try {
          const grant = action === "GET_STATUS" ? null : await request("/v1/admin/operations/confirm", session, requestBody);
          const result = await request("/v1/admin/deployments", session, { ...requestBody, ...(grant ? { confirmation: grant.confirmation } : {}) });
          setCreated(result); setApproved(false); history.refresh();
        } catch (failure) { setError(failure.message); } finally { setBusy(false); }
      }}>{busy ? "Submitting…" : "Confirm and run operation"}</Button>
      {error && <p role="alert">{error}</p>}{created && <p role="status">Created {created.id}. <a className="underline" href={`/cluster/deployments?id=${encodeURIComponent(created.id)}`}>Watch per-worker results</a></p>}
    </div></Card>}
    <Resource resource={history}>{({ deployments }) => <div className="space-y-3"><h2 id="operation-history" className="text-2xl font-semibold">Operation history</h2>{deployments.length ? deployments.map(deployment => <Card key={deployment.id} title={`${names[deployment.action] || deployment.action} · ${readableStatus(deployment.status)}`}><Link className="break-all underline" href={`/cluster/deployments?id=${encodeURIComponent(deployment.id)}`}>{deployment.id}</Link><p className="text-sm">{formatDate(deployment.created_at)} · {deployment.model_id ? `${deployment.model_id}@${deployment.version}` : "Worker operation"}</p></Card>) : <p>No deployments yet.</p>}</div>}</Resource>
  </>;
}
