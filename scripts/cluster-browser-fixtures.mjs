import assert from "node:assert/strict";
import fs from "node:fs";
import https from "node:https";
import { createHash, sign } from "node:crypto";
import forge from "node-forge";
import WebSocket from "ws";

export const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
export async function until(check, label, timeout = 20000) {
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) { if (await check()) return; await sleep(100); }
  throw new Error(`Timed out: ${label}`);
}
export function canonical(value) {
  if (Array.isArray(value)) return value.map(canonical);
  if (value && typeof value === "object") return Object.fromEntries(Object.keys(value).sort().map((key) => [key, canonical(value[key])]));
  return value;
}
export function signedModel(workload, privateKey) {
  const manifest = { model_id: `fixture-${workload}`, version: "1", workload, runtime: workload === "text" ? "llama.cpp" : "comfyui", runtime_version: "r1", min_vram_mb: 100, min_disk_bytes: 10, files: [{ path: workload === "text" ? "model.gguf" : "workflow.json", bytes: 1, sha256: "0".repeat(64), source_id: "fixture" }] };
  const bytes = Buffer.from(JSON.stringify(canonical(manifest)));
  return { manifest, signature_b64: sign(null, bytes, privateKey).toString("base64"), digest: createHash("sha256").update(bytes).digest("hex") };
}

export async function startMediaServer(videoPath) {
  const keys = forge.pki.rsa.generateKeyPair(2048);
  const cert = forge.pki.createCertificate();
  cert.publicKey = keys.publicKey;
  cert.serialNumber = "01";
  cert.validity.notBefore = new Date(Date.now() - 60000);
  cert.validity.notAfter = new Date(Date.now() + 3600000);
  cert.setSubject([{ name: "commonName", value: "127.0.0.1" }]);
  cert.setIssuer(cert.subject.attributes);
  cert.setExtensions([{ name: "subjectAltName", altNames: [{ type: 7, ip: "127.0.0.1" }] }]);
  cert.sign(keys.privateKey, forge.md.sha256.create());
  const image = Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jR1sAAAAASUVORK5CYII=", "base64");
  const video = fs.readFileSync(videoPath);
  const delivered = [];
  const server = https.createServer({ key: forge.pki.privateKeyToPem(keys.privateKey), cert: forge.pki.certificateToPem(cert) }, (request, response) => {
    const url = new URL(request.url, "https://fixture.invalid");
    if (url.searchParams.get("X-Amz-Algorithm") !== "AWS4-HMAC-SHA256" || !/^[0-9a-f]{64}$/.test(url.searchParams.get("X-Amz-Signature") || "") || url.searchParams.get("X-Amz-Expires") !== "120") {
      response.writeHead(403).end(); return;
    }
    delivered.push(url.pathname);
    const isVideo = url.pathname.endsWith(".mp4");
    const bytes = isVideo ? video : image;
    response.writeHead(200, { "Content-Type": isVideo ? "video/mp4" : "image/png", "Content-Length": bytes.length, "Cache-Control": "no-store" });
    response.end(bytes);
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  return { endpoint: `https://127.0.0.1:${server.address().port}`, image, video, delivered, close: () => new Promise((resolve) => server.close(resolve)) };
}

export async function connectWorker({ base, id, token, models, db, media, faults }) {
  const socket = new WebSocket(`${base.replace("http:", "ws:")}/ws/v1/workers`);
  const assignments = [];
  const operations = [];
  let session = "", heartbeat, stopped = false;
  const fixture = { socket, assignments, operations, holdOperations: false, failOperation: false, close() { stopped = true; clearInterval(heartbeat); socket.close(); } };
  function send(type, data = {}) {
    if (socket.readyState === WebSocket.OPEN) socket.send(JSON.stringify({ v: 1, type, session_id: session, ts: new Date().toISOString(), ...data }));
  }
  const registration = {
    hostname: `local-protocol-${id}`, os_info: "fixture",
    vram_total_mb: 32768, vram_free_mb: 32000, disk_free_bytes: 100000, capacity: 1, runtime_healthy: true,
    telemetry: { gpus: [{ name: "Protocol fixture GPU", driver_version: "fixture", temperature_c: 45, utilization_percent: 12 }] },
    models: models.map(({ manifest, digest }) => ({ model_id: manifest.model_id, version: manifest.version, manifest_sha256: digest, runtime_version: "r1", verified: true, is_loaded: true })),
  };
  const healthy = () => send("HEARTBEAT", registration);
  async function job(frame) {
    assignments.push(frame);
    const attempt = (await db.query("SELECT attempt_no FROM job_attempts WHERE attempt_id=$1", [frame.attempt_id])).rows[0].attempt_no;
    const identity = { job_id: frame.job_id, attempt_id: frame.attempt_id, lease_id: frame.lease_id };
    const emit = (type, seq, extra = {}) => send(type, { ...identity, seq, ...extra });
    emit("JOB_ACCEPT", 1);
    await until(async () => (await db.query("SELECT status FROM job_attempts WHERE attempt_id=$1", [frame.attempt_id])).rows[0]?.status === "RUNNING", "worker accept persisted");
    const workload = frame.request.workload;
    if (workload === "text") {
      const reset = JSON.stringify(frame.request.input).includes("reset-fixture");
      const text = reset && attempt === 1 ? "DISCARDED ATTEMPT" : "Verified final output";
      emit("TOKEN_BATCH", 2, { tokens: [{ choices: [{ index: 0, delta: { content: text } }] }] });
      if (JSON.stringify(frame.request.input).includes("cancel-fixture")) return;
      await sleep(1200);
      if (stopped) return;
      if (reset && attempt === 1) {
        emit("JOB_FAILED", 3, { error: "fixture interruption" });
        await until(async () => (await db.query("SELECT status FROM job_attempts WHERE attempt_id=$1", [frame.attempt_id])).rows[0]?.status === "INTERRUPTED", "worker failure persisted");
        send("REGISTER", registration); healthy();
      } else {
        emit("JOB_COMPLETE", 3, { result: { choices: [{ message: { content: text } }], usage: { completion_tokens: 4 } }, timing: { load_ms: 10, inference_ms: 1200, first_token_ms: 20, generation_ms: 1000, completion_tokens: 4 } });
      }
    } else {
      const format = workload === "video" ? "mp4" : "png";
      const bytes = workload === "video" ? media.video : media.image;
      const grant = `grant-${frame.attempt_id}`, asset = `asset-${frame.attempt_id}`;
      // Storage upload verification is covered by the Rust storage tests. This
      // isolated browser fixture seeds its verified receipt on a real attempt;
      // settlement, ownership, signed delivery and rendering use real routes.
      await db.query("INSERT INTO media_upload_grants(id,asset_id,job_id,attempt_id,worker_id,session_id,user_id,workload,resource_type,format,object_key,sha256,bytes,artifact_index,state,expires_at,verified_at) SELECT $1,$2,j.id,$3,$4,$5,j.user_id,$6,$6,$7,$8,$9,$10,0,'verified',now()+interval '15 minutes',now() FROM jobs j WHERE j.id=$11", [grant, asset, frame.attempt_id, id, session, workload, format, `browser/${asset}.${format}`, createHash("sha256").update(bytes).digest("hex"), bytes.length, frame.job_id]);
      await sleep(500);
      emit("JOB_COMPLETE", 2, { result: { media: [{ grant_id: grant }] } });
    }
  }
  socket.on("message", (raw) => {
    let frame;
    try { frame = JSON.parse(raw.toString()); } catch { faults.push("Invalid synthetic worker frame"); return; }
    if (frame.type === "AUTH_OK") {
      session = frame.session_id;
      send("REGISTER", registration);
      heartbeat = setInterval(healthy, 2000);
    }
    if (frame.type === "JOB_ASSIGN") job(frame).catch((error) => { if (!stopped) faults.push(`worker fixture: ${error.message}`); });
    if (frame.type === "MODEL_OPERATION") {
      operations.push(frame);
      if (fixture.holdOperations) return;
      const success = !fixture.failOperation;
      fixture.failOperation = false;
      send("OP_RESULT", { operation_id: frame.operation_id, seq: 1, stage: "complete", success });
      send("REGISTER", registration); healthy();
    }
    if (frame.type === "JOB_CANCEL") send("JOB_FAILED", { job_id: frame.job_id, attempt_id: frame.attempt_id, lease_id: frame.lease_id, seq: 3, cancelled: true });
  });
  socket.on("error", (error) => { if (!stopped) faults.push(`worker socket: ${error.message}`); });
  await new Promise((resolve, reject) => { socket.once("open", resolve); socket.once("error", reject); });
  send("AUTH", { worker_id: id, token });
  await until(() => Boolean(session), `${id} AUTH_OK`);
  await until(async () => (await db.query("SELECT status FROM workers WHERE id=$1", [id])).rows[0]?.status === "online", `${id} registration`);
  assert.ok(session);
  return fixture;
}
