"use client";

import { useState } from "react";
import Link from "next/link";
import { Button, Card, Input } from "@/shared/components";
import { JsonView, request, useResource, useSession } from "./client";

const emptyFile = () => ({ path: "", url: "", bytes: "", sha256: "" });

export default function StoredPackages() {
  const session = useSession();
  const saved = useResource("/v1/admin/packages", 3000);
  const fleet = useResource("/v1/admin/workers", 5000);
  const [kind, setKind] = useState("huggingface");
  const [repo, setRepo] = useState("ibm-granite/granite-docling-v2-500m");
  const [revision, setRevision] = useState("");
  const [name, setName] = useState("");
  const [files, setFiles] = useState([emptyFile()]);
  const [recipe, setRecipe] = useState(null);
  const [recipeDigest, setRecipeDigest] = useState("");
  const [selected, setSelected] = useState([]);
  const [root, setRoot] = useState("models");
  const [path, setPath] = useState("granite-docling-v2-500m");
  const [source, setSource] = useState("");
  const [target, setTarget] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [message, setMessage] = useState("");
  const [deployment, setDeployment] = useState(null);
  const workers = fleet.data?.workers || [];
  const locations = (saved.data?.locations || []).filter(location => recipe && location.package_sha256 === recipeDigest);
  const sourceLocation = locations.find(location => `${location.worker_id}:${location.storage_root}:${location.path}` === source);
  const run = async action => {
    setBusy(true); setError(""); setMessage(""); setDeployment(null);
    try { await action(); saved.refresh(); } catch (failure) { setError(failure.message); } finally { setBusy(false); }
  };
  const download = async value => {
    if (!selected.length) throw new Error("Select at least one target worker.");
    const result = await request("/v1/admin/packages/download", session, { recipe:value, storage_root:root, path, workers:selected });
    setDeployment(result.id); setMessage("Signed download created. Files are verified before the stored directory becomes available.");
  };
  const update = (index, key, value) => { setFiles(current => current.map((file, at) => at === index ? { ...file, [key]:value } : file)); setRecipe(null); };
  const invalidate = setter => event => { setter(event.target.value); setRecipe(null); };
  return <Card title="Store and sync model files"><div className="space-y-5">
    <p>Download a pinned repository or custom HTTPS files to worker storage. Stored packages keep their recipe and verified path separately from inference integrations.</p>
    <label className="block">Package source<select aria-label="Package source" className="mt-1 block w-full rounded border bg-surface-2 p-2" value={kind} onChange={event => { setKind(event.target.value); setRecipe(null); }}><option value="huggingface">Hugging Face repository</option><option value="custom">Custom HTTPS files</option></select></label>
    {kind === "huggingface" ? <div className="grid gap-3 md:grid-cols-2"><Input id="stored-repo" label="Hugging Face repository" value={repo} onChange={invalidate(setRepo)} /><Input id="stored-revision" label="Branch, tag, or commit" value={revision} onChange={invalidate(setRevision)} hint="Blank uses main and resolves it to an immutable commit." /></div> : <><div className="grid gap-3 md:grid-cols-2"><Input id="stored-name" label="Package name" value={name} onChange={invalidate(setName)} /><Input id="stored-version" label="Immutable package version" value={revision} onChange={invalidate(setRevision)} /></div>{files.map((file,index) => <fieldset key={index} className="grid gap-3 rounded border border-border p-3 md:grid-cols-2"><legend>File {index+1}</legend><Input id={`stored-file-${index}-path`} label="Relative file path" value={file.path} onChange={event => update(index,"path",event.target.value)} /><Input id={`stored-file-${index}-url`} label="Approved HTTPS download URL" type="url" value={file.url} onChange={event => update(index,"url",event.target.value)} /><Input id={`stored-file-${index}-bytes`} label="Exact file length in bytes" type="number" min="1" value={file.bytes} onChange={event => update(index,"bytes",event.target.value)} /><Input id={`stored-file-${index}-sha`} label="SHA-256" value={file.sha256} onChange={event => update(index,"sha256",event.target.value.toLowerCase())} />{files.length > 1 && <Button variant="outline" onClick={() => { setFiles(current => current.filter((_,at) => at !== index)); setRecipe(null); }}>Remove file {index+1}</Button>}</fieldset>)}<Button disabled={files.length >= 128 || busy} variant="outline" onClick={() => setFiles(current => [...current,emptyFile()])}>Add file</Button><p className="text-sm">Custom source URLs must be approved by MODEL_REPO_BASE_URL on the master and repository_bases on the worker. Supply the publisher’s exact length and SHA-256.</p></>}
    <Button disabled={busy} onClick={() => run(async () => {
      if (kind === "huggingface") {
        const result = await request("/v1/admin/packages/huggingface",session,{repo,...(revision.trim() ? {revision:revision.trim()} : {})});
        setRecipe(result.recipe); setRecipeDigest(result.sha256); setSource(""); setTarget(""); setMessage(`Pinned ${result.recipe.files.length} files · ${result.bytes.toLocaleString()} bytes · commit ${result.recipe.revision}`);
      } else {
        const value = {name:name.trim(),revision:revision.trim(),source:"custom-https",files:files.map(file => ({...file,bytes:Number(file.bytes)}))};
        const result = await request("/v1/admin/packages/validate",session,value); setRecipe(value); setRecipeDigest(result.sha256); setSource(""); setTarget(""); setMessage("Custom recipe validated. Every download will verify these lengths and hashes.");
      }
    })}>{busy ? "Working…" : "Prepare verified recipe"}</Button>
    <fieldset className="space-y-2"><legend className="font-medium">Download targets</legend>{workers.map(worker => <label key={worker.id} className="flex gap-2 rounded border border-border p-3"><input type="checkbox" checked={selected.includes(worker.id)} onChange={() => setSelected(current => current.includes(worker.id) ? current.filter(id => id !== worker.id) : [...current,worker.id])} /><span>{worker.id} · {worker.status}<span className="block text-sm">{Object.entries(worker.capabilities_json?.storage_roots || {}).map(([alias,location]) => `${alias}: ${location}`).join(" · ") || "Storage aliases not advertised"}</span></span></label>)}{!workers.length && <p>No registered workers.</p>}</fieldset>
    <div className="grid gap-3 md:grid-cols-2"><Input id="stored-root" label="Destination storage alias" value={root} onChange={event => setRoot(event.target.value)} hint="A locally approved alias can point to a separate drive or data folder." /><Input id="stored-path" label="Relative destination directory" value={path} onChange={event => setPath(event.target.value)} hint="Example: document-models/granite-v2. Existing verified copies are reused; different contents are rejected." /></div>
    <p className="text-sm">The worker saves the resolved absolute path and recipe in forest.package.json, state/model-locations.json, and operations.sqlite. The master stores the verified receipt in PostgreSQL.</p>
    <Button disabled={busy || !recipe || !selected.length} onClick={() => run(() => download(recipe))}>Download through master</Button>
    {recipe && <><details><summary>Review recipe files and SHA-256 values</summary><JsonView value={recipe} /></details><fieldset className="space-y-3 rounded border border-border p-3"><legend className="font-medium">Direct LAN sync of this package</legend><label className="block">Verified source location<select aria-label="Verified source location" value={source} className="mt-1 block w-full rounded border bg-surface-2 p-2" onChange={event => { setSource(event.target.value); setTarget(""); }}><option value="">Choose an existing verified copy</option>{locations.map(location => <option key={`${location.worker_id}:${location.storage_root}:${location.path}`} value={`${location.worker_id}:${location.storage_root}:${location.path}`}>{location.worker_id} · {location.resolved_path}</option>)}</select></label><label className="block">LAN destination worker<select aria-label="LAN destination worker" value={target} className="mt-1 block w-full rounded border bg-surface-2 p-2" onChange={event => setTarget(event.target.value)}><option value="">Choose a different worker</option>{workers.filter(worker => worker.id !== sourceLocation?.worker_id && worker.capabilities_json?.lan_sync).map(worker => <option key={worker.id} value={worker.id}>{worker.id} · {worker.status}</option>)}</select></label><p className="text-sm">Uses the destination alias and directory above. Bytes travel directly between workers over pinned HTTPS on their private network. No provider download is used for this operation.</p><Button disabled={busy || !sourceLocation || !target} onClick={() => run(async () => {
      const result = await request("/v1/admin/packages/sync",session,{recipe,storage_root:root,path,source_worker:sourceLocation.worker_id,source_storage_root:sourceLocation.storage_root,source_path:sourceLocation.path,destination_worker:target});
      setDeployment(result.id); setMessage("Direct LAN sync created. The destination verifies every file and records its source worker.");
    })}>Sync verified bytes over LAN</Button></fieldset></>}
    {saved.error && <p role="alert">{saved.error}</p>}
    {saved.data?.packages?.length > 0 && <div className="space-y-3"><h3 className="text-lg font-medium">Saved recipes</h3>{saved.data.packages.map(value => <div key={value.sha256} className="space-y-2 rounded border border-border p-3"><p>{value.name}@{value.revision}</p><div className="flex flex-wrap gap-2"><Button variant="outline" onClick={() => { setRecipe(value.recipe); setRecipeDigest(value.sha256); setSource(""); setTarget(""); setMessage("Saved recipe loaded. Choose the target directory and workers."); }}>Load saved recipe</Button><Button disabled={busy || !selected.length} onClick={() => run(() => download(value.recipe))}>Repeat download</Button></div></div>)}</div>}
    {saved.data?.locations?.length > 0 && <div className="space-y-2"><h3 className="text-lg font-medium">Verified stored locations</h3>{saved.data.locations.map(location => <div key={`${location.worker_id}:${location.storage_root}:${location.path}`} className="rounded border border-border p-3"><p>{location.worker_id} · {location.recipe.name}@{location.recipe.revision}</p><p className="break-all">{location.resolved_path}</p><p className="text-sm">{location.source_worker_id ? `Synced from ${location.source_worker_id}` : "Provider recipe download"} · {location.transferred_bytes.toLocaleString()} transferred bytes · {location.verified_at}</p></div>)}</div>}
    {message && <p role="status">{message}</p>}{deployment && <Link className="block underline" href={`/cluster/deployments?id=${encodeURIComponent(deployment)}`}>Watch deployment {deployment}</Link>}{error && <p role="alert">{error}</p>}
    <p className="text-sm">Sensitive operations require a recent verification in <Link href="/cluster/security" className="underline">Security</Link>.</p>
  </div></Card>;
}
