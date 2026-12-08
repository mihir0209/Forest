#!/usr/bin/env node
// Local Rust master and PostgreSQL. Workers and model integrations are enrolled
// separately; this launcher never manufactures fleet state or inference output.
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import net from "node:net";
import { spawn, spawnSync } from "node:child_process";
import { randomBytes, createPrivateKey, createPublicKey } from "node:crypto";
import { parseEnv } from "node:util";
import { fileURLToPath } from "node:url";
import pg from "pg";

const script = fileURLToPath(import.meta.url);
const root = path.resolve(path.dirname(script), "..");
const dir = path.resolve(process.env.FOREST_PREVIEW_DIR || path.join(os.homedir(), ".local/state/forest-preview"));
const envFile = path.join(dir, "master.env");
const receipt = path.join(dir, "runtime.json");
const container = `forest-local-preview-${process.getuid?.() ?? "user"}`;
const command = process.argv[2] || "status";
fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
fs.chmodSync(dir, 0o700);
function docker(...args) {
  const result = spawnSync("docker", args, { encoding: "utf8" });
  if (result.status !== 0) throw new Error(`Docker ${args[0]} failed: ${result.stderr.trim()}`);
  return result.stdout.trim();
}
function readReceipt() { try { return JSON.parse(fs.readFileSync(receipt, "utf8")); } catch { return null; } }
function alive(pid) { try { process.kill(pid, 0); return true; } catch { return false; } }
async function freePort(preferred = 0) {
  const server = net.createServer();
  await new Promise((resolve, reject) => { server.once("error", reject); server.listen(preferred, "127.0.0.1", resolve); });
  const port = server.address().port;
  await new Promise((resolve) => server.close(resolve));
  return port;
}
function writePrivate(file, value) { fs.writeFileSync(file, value, { mode: 0o600 }); fs.chmodSync(file, 0o600); }
function loadEnv() { return parseEnv(fs.readFileSync(envFile, "utf8")); }
async function until(check, description, timeout = 30000) {
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) {
    if (await check()) return;
    await new Promise((resolve) => setTimeout(resolve, 250));
  }
  throw new Error(`Timed out: ${description}`);
}
const localUrl = (env) => `http://127.0.0.1:${env.PORT}`;

if (command === "credentials") {
  const env = loadEnv();
  console.log(`URL: ${localUrl(env)}/login\nEmail: leave blank (bootstrap administrator)\nPassword: ${env.INITIAL_PASSWORD}\nPrivate env: ${envFile}`);
} else if (command === "status") {
  const state = readReceipt();
  console.log(JSON.stringify(state && alive(state.pid) ? state : { status: "stopped", directory: dir }, null, 2));
} else if (command === "stop") {
  const state = readReceipt();
  if (state && alive(state.pid)) {
    // Verify ownership of the PID before sending a signal to a persisted PID.
    const args = spawnSync("ps", ["-p", String(state.pid), "-o", "args="], { encoding: "utf8" }).stdout || "";
    assert.ok(args.includes(script) && args.includes("run"), "Refusing to signal a reused process ID");
    process.kill(state.pid, "SIGTERM");
    await until(() => !alive(state.pid) || readReceipt()?.status === "stopped", "preview shutdown", 15000);
  }
  const info = spawnSync("docker", ["inspect", "--format", '{{index .Config.Labels "forest.scope"}}', container], { encoding: "utf8" });
  if (info.status === 0 && info.stdout.trim() === "local-preview") docker("stop", "--time", "5", container);
  console.log("Local master stopped. Its private environment and PostgreSQL data are retained for restart.");
} else if (command === "start") {
  const existing = readReceipt();
  if (existing?.status === "ready" && alive(existing.pid)) { console.log(JSON.stringify(existing, null, 2)); process.exit(0); }
  const log = fs.openSync(path.join(dir, "preview.log"), "a", 0o600);
  const child = spawn(process.execPath, [script, "run"], { cwd: root, detached: true, stdio: ["ignore", log, log], env: { ...process.env, FOREST_PREVIEW_DIR: dir } });
  fs.closeSync(log); child.unref();
  await until(() => {
    const state = readReceipt();
    if (state?.pid === child.pid && state.status === "failed") throw new Error(`Preview startup failed; inspect ${path.join(dir, "preview.log")}`);
    if (!alive(child.pid)) throw new Error(`Preview exited; inspect ${path.join(dir, "preview.log")}`);
    return state?.pid === child.pid && state.status === "ready";
  }, `preview readiness (inspect ${path.join(dir, "preview.log")})`, 45000);
  console.log(JSON.stringify(readReceipt(), null, 2));
  console.log(`Retrieve your local login: node ${script} credentials`);
} else if (command === "run") {
  let master;
  let closing = false;
  writePrivate(receipt, JSON.stringify({ status: "starting", pid: process.pid }, null, 2));
  async function stop(exitCode = 0) {
    if (closing) return; closing = true;
    if (master && master.exitCode === null) {
      master.kill("SIGTERM");
      await until(() => master.exitCode !== null || master.signalCode !== null, "master shutdown", 10000).catch(() => master.kill("SIGKILL"));
    }
    writePrivate(receipt, JSON.stringify({ ...readReceipt(), status: exitCode ? "failed" : "stopped" }, null, 2));
    process.exit(exitCode);
  }
  process.on("SIGTERM", () => stop()); process.on("SIGINT", () => stop());
  try {
    if (!fs.existsSync(envFile)) {
      const port = await freePort(20127).catch(() => freePort());
      const pgPort = await freePort();
      const seed = randomBytes(32);
      const key = createPrivateKey({ key: Buffer.concat([Buffer.from("302e020100300506032b657004220420", "hex"), seed]), format: "der", type: "pkcs8" });
      const pub = createPublicKey(key).export({ format: "der", type: "spki" }).subarray(-32);
      const signing = Buffer.concat([Buffer.from("3053020101300506032b657004220420", "hex"), seed, Buffer.from("a123032100", "hex"), pub]);
      const values = {
        HOST: "127.0.0.1", PORT: String(port), DATABASE_URL: `postgres://forest:${randomBytes(24).toString("hex")}@127.0.0.1:${pgPort}/forest?sslmode=disable`,
        DATA_DIR: path.join(dir, "data"), JWT_SECRET: randomBytes(48).toString("hex"), INITIAL_PASSWORD: randomBytes(24).toString("base64url"),
        ADMIN_API_TOKEN: randomBytes(48).toString("hex"), FOREST_MFA_KEY_B64: randomBytes(32).toString("base64"),
        WORKER_SIGNING_PRIVATE_KEY: signing.toString("base64"),
        NODE_ENV: "development", AUTH_COOKIE_SECURE: "false", AUTH_COOKIE_INSECURE_LOCAL_DEV: "true", ALLOWED_ORIGINS: `http://127.0.0.1:${port},http://localhost:${port}`,
        TELEGRAM_BOT_TOKEN: "", TELEGRAM_WEBHOOK_SECRET: randomBytes(24).toString("hex"), TELEGRAM_WEBHOOK_URL: "",
        TELEGRAM_ADMIN_IDS: "", TELEGRAM_ALLOWED_USER_IDS: "", NO_NODE: "1", STANDALONE: "1", RUST_LOG: "warn",
      };
      writePrivate(envFile, "# Private local master configuration. Never commit this file.\n" + Object.entries(values).map(([key, value]) => `${key}=${JSON.stringify(value)}`).join("\n") + "\n");
    }
    const env = loadEnv();
    // This local launcher may only manage its own loopback database/container.
    const url = new URL(env.DATABASE_URL);
    assert.equal(url.hostname, "127.0.0.1");
    assert.equal(env.HOST, "127.0.0.1");
    const origins = new Set((env.ALLOWED_ORIGINS || "").split(",").map((origin) => origin.trim()));
    assert.ok(origins.has(localUrl(env)), "Allow the master's exact loopback origin in ALLOWED_ORIGINS");
    const info = spawnSync("docker", ["inspect", "--format", '{{index .Config.Labels "forest.scope"}}', container], { encoding: "utf8" });
    if (info.status === 0) {
      assert.equal(info.stdout.trim(), "local-preview", "Container name belongs to another workload");
      docker("start", container);
    } else docker("run", "-d", "--name", container, "--label", "forest.scope=local-preview", "-p", `127.0.0.1:${url.port}:5432`, "-e", "POSTGRES_USER=forest", "-e", "POSTGRES_DB=forest", "-e", `POSTGRES_PASSWORD=${url.password}`, "postgres:16-alpine");
    await until(async () => {
      const connection = new pg.Client({ connectionString: url.href });
      try { await connection.connect(); await connection.end(); return true; } catch { await connection.end().catch(() => {}); return false; }
    }, "preview PostgreSQL readiness");
    const binary = process.env.BROWSER_RUST_BINARY || path.join(root, "rust/app/target/release/9r");
    assert.ok(fs.existsSync(binary), "Build the embedded binary with ./build.sh --rebuild-ui first");
    master = spawn(binary, ["serve"], { cwd: root, env: { PATH: process.env.PATH, HOME: os.homedir(), ...env }, stdio: ["ignore", "inherit", "inherit"] });
    master.once("exit", () => { if (!closing) stop(1); });
    const base = localUrl(env);
    await until(async () => { try { return (await fetch(`${base}/ready`)).ok; } catch { return false; } }, "preview Rust readiness");
    writePrivate(receipt, JSON.stringify({ status: "ready", mode: "real-master", pid: process.pid, masterPid: master.pid, url: `${base}/login`, localhostUrl: `http://localhost:${env.PORT}/login`, directory: dir, environment: envFile, stop: `node ${script} stop` }, null, 2));
    console.log("Local master ready. Only enrolled workers and configured integrations are available.");
  } catch (error) { console.error(error.message); await stop(1); }
} else throw new Error("Usage: node scripts/cluster-preview.mjs start|status|credentials|stop");
