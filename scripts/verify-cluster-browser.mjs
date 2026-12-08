#!/usr/bin/env node
// Real browser acceptance against the compiled Rust server and a disposable PG database.
// No request interception, production configuration, network provider, or physical worker.
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import net from "node:net";
import { spawn } from "node:child_process";
import { randomBytes, createPrivateKey, createPublicKey, createHmac } from "node:crypto";
import { fileURLToPath } from "node:url";
import pg from "pg";
import { chromium } from "playwright-core";
import { connectWorker, signedModel, startMediaServer, until } from "./cluster-browser-fixtures.mjs";
import { startTelegramFixture } from "./cluster-telegram-fixture.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const pgUrl = new URL(process.env.TEST_DATABASE_URL || "postgres://forest@127.0.0.1:55439/postgres?sslmode=disable");
assert.ok(["127.0.0.1", "localhost", "[::1]"].includes(pgUrl.hostname), "Only loopback PostgreSQL is allowed");
const evidence = path.resolve(process.env.BROWSER_EVIDENCE_DIR || path.join(root, ".superpowers/sdd/FOREST_IMPLEMENTATION_PLAN/task-8b-browser"));
fs.mkdirSync(evidence, { recursive: true });
const temporary = fs.mkdtempSync(path.join(os.tmpdir(), "forest-browser-"));
const database = `forest_browser_${Date.now()}_${randomBytes(3).toString("hex")}`;
const adminDb = new pg.Client({ connectionString: pgUrl.href });
let db, server, browser, media, telegram;
const workers = [];
const faults = [];
const expected = new Set();
const allow = (status, route) => expected.add(`${status} ${route}`);
allow(401, "/api/auth/status"); // Login's intentional unauthenticated status probe.
const checkpoint = (name) => console.log(`PASS ${name}`);
const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const checkText = (page, text) => page.getByText(text, { exact: false }).first().waitFor({ state: "visible" });

function totp(secret, counterOffset = 0) {
  const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
  const bits = [...secret].map((letter) => alphabet.indexOf(letter).toString(2).padStart(5, "0")).join("");
  const key = Buffer.from((bits.match(/.{8}/g) || []).map((byte) => parseInt(byte, 2)));
  const counter = Buffer.alloc(8);
  counter.writeBigUInt64BE(BigInt(Math.floor(Date.now() / 30000) + counterOffset));
  const digest = createHmac("sha1", key).update(counter).digest();
  const offset = digest[19] & 15;
  return String((digest.readUInt32BE(offset) & 0x7fffffff) % 1000000).padStart(6, "0");
}

async function freePort() {
  const socket = net.createServer();
  await new Promise((resolve) => socket.listen(0, "127.0.0.1", resolve));
  const port = socket.address().port;
  await new Promise((resolve) => socket.close(resolve));
  return port;
}

try {
  await adminDb.connect();
  await adminDb.query(`CREATE DATABASE "${database}"`);
  pgUrl.pathname = `/${database}`;
  db = new pg.Client({ connectionString: pgUrl.href });
  await db.connect();
  const port = await freePort();
  const base = `http://127.0.0.1:${port}`;
  const credential = randomBytes(24).toString("base64url");
  const seed = randomBytes(32);
  const privateKey = createPrivateKey({ key: Buffer.concat([Buffer.from("302e020100300506032b657004220420", "hex"), seed]), format: "der", type: "pkcs8" });
  const publicKey = createPublicKey(privateKey).export({ format: "der", type: "spki" }).subarray(-32);
  const ringPrivate = Buffer.concat([Buffer.from("3053020101300506032b657004220420", "hex"), seed, Buffer.from("a123032100", "hex"), publicKey]);
  media = await startMediaServer(path.join(root, "tests/fixtures/cluster-browser.mp4"));
  const webhookSecret = randomBytes(24).toString("hex");
  const webhookUrl = "https://forest.example.com/telegram/webhook";
  telegram = await startTelegramFixture({ secret: webhookSecret, webhookUrl });
  const log = fs.openSync(path.join(evidence, "server.log"), "w", 0o600);
  server = spawn(process.env.BROWSER_RUST_BINARY || path.join(root, "rust/app/target/debug/9r"), [], {
    cwd: root,
    env: {
      PATH: process.env.PATH, HOME: temporary, DATA_DIR: temporary,
      DATABASE_URL: pgUrl.href, POSTGRES_URL: "", HOST: "127.0.0.1", PORT: String(port),
      NO_NODE: "1", STANDALONE: "1", JWT_SECRET: randomBytes(48).toString("hex"),
      "INITIAL_PASSWORD": credential, FOREST_MFA_KEY_B64: randomBytes(32).toString("base64"),
      WORKER_SIGNING_PRIVATE_KEY: ringPrivate.toString("base64"),
      NODE_ENV: "development", AUTH_COOKIE_SECURE: "false", AUTH_COOKIE_INSECURE_LOCAL_DEV: "true",
      ALLOWED_ORIGINS: base, TELEGRAM_BOT_TOKEN: "", TELEGRAM_WEBHOOK_SECRET: webhookSecret,
      TELEGRAM_WEBHOOK_URL: webhookUrl, FOREST_TELEGRAM_TEST_URL: telegram.endpoint,
      TELEGRAM_ADMIN_IDS: "1234", TELEGRAM_ALLOWED_USER_IDS: "1234", RUST_LOG: "warn",
      MEDIA_STORAGE_BACKEND: "s3", MEDIA_S3_ENDPOINT: media.endpoint, MEDIA_S3_BUCKET: "fixture",
      MEDIA_S3_REGION: "us-east-1", MEDIA_S3_ACCESS_KEY_ID: "fixture", MEDIA_S3_SECRET_ACCESS_KEY: randomBytes(32).toString("hex"),
    }, stdio: ["ignore", log, log],
  });
  fs.closeSync(log);
  let ready = false;
  for (let attempt = 0; attempt < 100; attempt++) {
    if (server.exitCode !== null) throw new Error(`Rust server exited ${server.exitCode}; inspect server.log`);
    try { if ((await fetch(`${base}/ready`)).ok) { ready = true; break; } } catch {}
    await delay(200);
  }
  assert.ok(ready, "Rust readiness deadline exceeded");
  const schemas = (await db.query("SELECT nspname FROM pg_namespace WHERE nspname ~ '^nr_[0-9a-f]{16}$'")).rows;
  assert.equal(schemas.length, 1, "Disposable database must contain exactly one Forest schema");
  const schema = schemas[0].nspname;
  const schemaSql = `"${schema}"`;
  await db.query(`SET search_path TO ${schemaSql}`);
  browser = await chromium.launch({ executablePath: process.env.CHROME_PATH || "/usr/bin/google-chrome", headless: true, args: ["--no-sandbox", "--disable-dev-shm-usage"] });
  const contexts = [];
  async function pageFor() {
    const context = await browser.newContext({ viewport: { width: 1440, height: 1050 }, ignoreHTTPSErrors: true });
    contexts.push(context);
    const page = await context.newPage();
    page.setDefaultTimeout(15000);
    page.on("pageerror", (error) => faults.push(`pageerror ${error.message}`));
    page.on("console", (message) => {
      if (message.type() !== "error") return;
      const location = message.location().url;
      // Chromium emits a console line for HTTP errors already checked below.
      if (/Failed to load resource: the server responded with a status of/.test(message.text()) && location) return;
      faults.push(`console.error ${message.text()}`);
    });
    page.on("response", (response) => {
      const url = new URL(response.url());
      if (response.status() >= 400 && !expected.has(`${response.status()} ${url.pathname}`)) faults.push(`HTTP ${response.status()} ${url.pathname}`);
    });
    page.on("requestfailed", (request) => {
      if (!request.failure()?.errorText.includes("ERR_ABORTED")) faults.push(`requestfailed ${new URL(request.url()).pathname}: ${request.failure()?.errorText}`);
    });
    return page;
  }
  async function login(page, email = "") {
    await page.goto(`${base}/login`);
    await page.locator("#email").fill(email);
    await page.locator('input[type="password"]:visible').fill(credential);
    await page.getByRole("button", { name: "Login", exact: true }).click();
    await page.waitForURL(`${base}${email.startsWith("user") ? "/cluster/chat" : "/cluster"}`);
    await page.getByRole("heading", { name: email.startsWith("user") ? "Cluster chat" : "Fleet", exact: true }).waitFor();
  }
  async function api(page, route, body, method = "POST") {
    return page.evaluate(async ({ route, body, method }) => {
      const response = await fetch(route, { method, headers: { "Content-Type": "application/json" }, ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
      return { status: response.status, data: await response.json().catch(() => null) };
    }, { route, body, method });
  }
  async function rejectedAction(page, button, route, status, { retainAcrossPolling = false } = {}) {
    const original = await button.elementHandle();
    assert.ok(original, `Expected action button for ${route}`);
    const actionError = button.locator("xpath=..").getByRole("alert");
    const responsePromise = page.waitForResponse((response) => {
      const url = new URL(response.url());
      return url.pathname === route && response.status() === status;
    });
    await button.click();
    const response = await responsePromise;
    assert.equal(response.status(), status);
    await delay(250);
    assert.equal(await original.evaluate((element) => element.isConnected), true, `${route} unexpectedly refreshed or unmounted its action`);
    assert.equal(await page.getByText("Loading…", { exact: true }).count(), 0, `${route} unexpectedly entered the resource loading branch`);
    await actionError.filter({ hasText: `${status}:` }).waitFor({ state: "visible" });
    if (retainAcrossPolling) {
      await delay(5200);
      assert.equal(await original.evaluate((element) => element.isConnected), true, `${route} action unmounted during polling`);
      await actionError.filter({ hasText: `${status}:` }).waitFor({ state: "visible" });
    }
    return response;
  }
  const quoteSqlLiteral = (value) => `'${String(value).replaceAll("'", "''")}'`;
  async function rejectFixtureUserUpdates(userId, run) {
    await db.query(`CREATE FUNCTION ${schemaSql}.fixture_reject_user_update() RETURNS trigger LANGUAGE plpgsql AS $guard$ BEGIN IF OLD.id = TG_ARGV[0] THEN RAISE EXCEPTION 'fixture mutation rejection'; END IF; RETURN NEW; END $guard$`);
    await db.query(`CREATE TRIGGER fixture_reject_user_update BEFORE UPDATE ON ${schemaSql}.users FOR EACH ROW EXECUTE FUNCTION ${schemaSql}.fixture_reject_user_update(${quoteSqlLiteral(userId)})`);
    try { await run(); }
    finally {
      await db.query(`DROP TRIGGER IF EXISTS fixture_reject_user_update ON ${schemaSql}.users`);
      await db.query(`DROP FUNCTION IF EXISTS ${schemaSql}.fixture_reject_user_update()`);
    }
  }
  const admin = await pageFor();
  await login(admin);
  await checkText(admin, "No workers enrolled.");
  checkpoint("persisted bootstrap admin login and hydrated Rust fleet");
  await admin.screenshot({ path: path.join(evidence, "fleet.png"), fullPage: true });

  await admin.goto(`${base}/cluster/security`);
  await admin.getByRole("heading", { name: "Telegram administration", exact: true }).waitFor();
  await checkText(admin, "Fixture mode:");
  assert.equal(await admin.getByRole("button", { name: "Register configured webhook", exact: true }).isDisabled(), true);
  await admin.getByRole("button", { name: "Create enrollment secret", exact: true }).click();
  const secret = await admin.getByLabel("Enrollment secret", { exact: true }).innerText();
  await admin.getByLabel("Six-digit code").fill(totp(secret, -1));
  await admin.getByRole("button", { name: "Verify MFA", exact: true }).click();
  await checkText(admin, "MFA verified for");
  await checkText(admin, "MFA enabled");
  checkpoint("MFA enrollment precedes privileged role creation; Telegram mutations initially disabled");

  await admin.getByRole("button", { name: "Check bot connection", exact: true }).click();
  await checkText(admin, "@forest_fixture_bot");
  await admin.getByRole("textbox", { name: /^Your numeric Telegram user ID/ }).fill("1234");
  await admin.getByRole("button", { name: "Link my Telegram ID", exact: true }).click();
  await checkText(admin, "Telegram ID linked to your account.");
  await admin.getByRole("button", { name: "Authorize my Telegram commands", exact: true }).click();
  await checkText(admin, "Telegram commands authorized");
  await admin.getByRole("button", { name: "Register configured webhook", exact: true }).click();
  await checkText(admin, "Webhook registered.");
  await admin.getByRole("button", { name: "Check bot connection", exact: true }).click();
  await checkText(admin, "registered to configured callback");
  await admin.getByRole("button", { name: "Send me a test message", exact: true }).click();
  await checkText(admin, "Test message queued");
  await until(() => telegram.calls.some((call) => call.method === "sendMessage" && call.body.chat_id === 1234), "test outbox delivered to Telegram fixture");
  const telegramRoute = "/api/cluster/admin/telegram";
  allow(400, `${telegramRoute}/test`);
  assert.equal((await api(admin, `${telegramRoute}/test`, { telegram_user_id: 2345 })).status, 400);
  const cookies = (await admin.context().cookies()).map(({ name, value }) => `${name}=${value}`).join("; ");
  const missingCsrf = await fetch(`${base}${telegramRoute}/webhook`, { method: "POST", headers: { Cookie: cookies, Origin: base, "Content-Type": "application/json" }, body: "{}" });
  assert.equal(missingCsrf.status, 403, "cookie Telegram mutation requires CSRF");
  await admin.goto(`${base}/cluster/security`); // Remove the enrollment secret before screenshots.
  await admin.getByLabel("Your linked Telegram IDs").waitFor();
  await admin.screenshot({ path: path.join(evidence, "telegram-desktop.png"), fullPage: true });
  await admin.setViewportSize({ width: 390, height: 844 });
  assert.equal(await admin.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth), true, "Security setup must fit a narrow viewport");
  await admin.screenshot({ path: path.join(evidence, "telegram-mobile-width.png"), fullPage: true });
  await admin.setViewportSize({ width: 1440, height: 1050 });
  checkpoint("Telegram setup forms: probe, own-ID link, MFA authorization, safe webhook registration, durable fixture delivery, CSRF and recipient refusal; desktop/narrow layout");

  await admin.getByRole("link", { name: "Users", exact: true }).click();
  await admin.getByRole("heading", { name: "Users, roles, and quotas" }).waitFor();
  for (const role of ["user", "operator"]) {
    await admin.getByLabel("Initial user credential").fill(credential);
    await admin.getByLabel(/^Email/).fill(`${role}@fixture.invalid`);
    await admin.getByLabel("Display name").fill(`Fixture ${role}`);
    await admin.locator('select[name="role"]').selectOption(role);
    await admin.getByLabel("daily_jobs", { exact: true }).first().fill("25");
    await admin.getByRole("button", { name: "Create user", exact: true }).click();
    await checkText(admin, `Created ${role}@fixture.invalid`);
  }
  await admin.getByLabel("Initial user credential").fill(credential);
  await admin.getByLabel(/^Email/).fill("mutation@fixture.invalid");
  await admin.getByLabel("Display name").fill("Fixture mutation");
  await admin.locator('select[name="role"]').selectOption("user");
  await admin.getByLabel("daily_jobs", { exact: true }).first().fill("25");
  await admin.getByRole("button", { name: "Create user", exact: true }).click();
  await checkText(admin, "Created mutation@fixture.invalid");
  checkpoint("real user creation form with persisted roles and quota overrides");
  const fixtureUserId = (await db.query("SELECT id FROM users WHERE email='mutation@fixture.invalid'")).rows[0].id;
  const fixtureUserRoute = `/api/admin/users/${encodeURIComponent(fixtureUserId)}`;
  const userRoleCard = admin.locator(".bg-surface").filter({ has: admin.getByLabel("Role for mutation@fixture.invalid", { exact: true }) });
  await admin.getByLabel("Role for mutation@fixture.invalid", { exact: true }).selectOption("operator");
  allow(400, fixtureUserRoute);
  await rejectFixtureUserUpdates(fixtureUserId, async () => {
    await rejectedAction(admin, userRoleCard.getByRole("button", { name: "Update role and revoke sessions", exact: true }), fixtureUserRoute, 400);
  });
  await admin.getByLabel("Role for mutation@fixture.invalid", { exact: true }).selectOption("operator");
  const roleSuccess = admin.waitForResponse((response) => new URL(response.url()).pathname === fixtureUserRoute && response.status() === 200);
  await userRoleCard.getByRole("button", { name: "Update role and revoke sessions", exact: true }).click();
  await roleSuccess;
  await until(async () => (await db.query("SELECT 1 FROM user_roles ur JOIN roles r ON r.id=ur.role_id WHERE ur.user_id=$1 AND r.name='operator'", [fixtureUserId])).rowCount === 1, "successful role retry persisted");
  checkpoint("failed user role update retains its error and successful retry persists");

  await rejectFixtureUserUpdates(fixtureUserId, async () => {
    await rejectedAction(admin, userRoleCard.getByRole("button", { name: "Disable user and revoke sessions", exact: true }), fixtureUserRoute, 400, { retainAcrossPolling: true });
  });
  const disableSuccess = admin.waitForResponse((response) => new URL(response.url()).pathname === fixtureUserRoute && response.status() === 200);
  await userRoleCard.getByRole("button", { name: "Disable user and revoke sessions", exact: true }).click();
  await disableSuccess;
  await until(async () => (await db.query("SELECT status FROM users WHERE id=$1", [fixtureUserId])).rows[0]?.status === "disabled", "successful disable retry persisted");
  checkpoint("failed user disable retains its error across polling and successful retry persists");
  const quotaForm = admin.locator("form").filter({ has: admin.getByRole("button", { name: "Save quotas for user@fixture.invalid", exact: true }) });
  await quotaForm.getByLabel("daily_jobs", { exact: true }).fill("30");
  await quotaForm.getByRole("button", { name: "Save quotas for user@fixture.invalid", exact: true }).click();
  await until(async () => (await db.query("SELECT quota_policy_json->>'daily_jobs' AS value FROM users WHERE email='user@fixture.invalid'")).rows[0]?.value === "30", "edited quota persisted");
  checkpoint("existing-user quota editing form persists and revokes sessions");

  const models = ["text", "image", "video"].map((kind) => signedModel(kind, privateKey));
  await admin.goto(`${base}/cluster/models`);
  for (const model of models) {
    await admin.getByLabel("Manifest JSON").fill(JSON.stringify(model.manifest));
    await admin.getByLabel("Ed25519 signature (base64)").fill(model.signature_b64);
    await admin.getByRole("button", { name: "Register manifest", exact: true }).click();
    await checkText(admin, `Registered ${model.manifest.model_id}@1.`);
  }
  checkpoint("three workload signed catalogue versions registered with the real form");
  for (const id of ["PC01", "PC02", "PC03"]) {
    const enrolled = await api(admin, "/v1/admin/workers/enroll", { worker_id: id });
    assert.equal(enrolled.status, 201);
    workers.push(await connectWorker({ base, id, token: enrolled.data.enrollment_token, models, db, media, faults }));
  }
  await db.query("UPDATE workers SET lan_group_id='fixture-lan'");
  await admin.goto(`${base}/cluster`);
  await checkText(admin, "Protocol fixture GPU");
  await admin.getByRole("link", { name: "PC01", exact: true }).click();
  await admin.getByRole("heading", { name: "Worker PC01", exact: true }).waitFor();
  await checkText(admin, "45 °C");
  await admin.screenshot({ path: path.join(evidence, "worker.png"), fullPage: true });
  checkpoint("real WS enrollment/register/heartbeat to hydrated fleet and finite worker detail");
  const user = await pageFor();
  await login(user, "user@fixture.invalid");
  for (const route of ["/cluster", "/cluster/models", "/cluster/worker?id=PC01", "/cluster/users", "/cluster/audit"]) {
    await user.goto(`${base}${route}`);
    await checkText(user, "Permission denied for this page.");
  }
  await user.goto(`${base}/dashboard/profile`);
  await user.waitForURL(`${base}/cluster/chat`);
  const operator = await pageFor();
  await login(operator, "operator@fixture.invalid");
  await operator.goto(`${base}/cluster/security`);
  assert.equal(await operator.getByRole("heading", { name: "Telegram administration", exact: true }).count(), 0);
  allow(403, telegramRoute);
  allow(403, `${telegramRoute}/probe`);
  assert.equal((await api(operator, telegramRoute, undefined, "GET")).status, 403);
  assert.equal((await api(operator, `${telegramRoute}/probe`, {})).status, 403);
  await operator.goto(`${base}/cluster/users`);
  await checkText(operator, "Permission denied for this page.");
  await operator.goto(`${base}/cluster/models`);
  await operator.getByRole("heading", { name: "Signed model catalogue", exact: true }).waitFor();
  assert.equal(await operator.getByRole("button", { name: "Register manifest" }).count(), 0);
  checkpoint("ordinary and operator landing, legacy redirect and denied routes");

  await user.goto(`${base}/cluster/chat`);
  for (const workload of ["text", "image", "video"]) {
    await user.getByLabel(/^Workload/).selectOption(workload);
    await user.getByLabel(/^Catalogue selector/).selectOption(`cluster/fixture-${workload}@1`);
    await user.locator('textarea[name="prompt"]').fill(workload === "text" ? "reset-fixture" : `local ${workload} fixture`);
    await user.getByRole("button", { name: "Submit job", exact: true }).click();
    await checkText(user, "Accepted job");
    if (workload === "text") {
      await checkText(user, "Verified final output");
      await checkText(user, "reset events 1");
      const timeline = user.getByText("Resumable attempt event timeline", { exact: true }).locator("..");
      assert.equal(await timeline.getByText("DISCARDED ATTEMPT", { exact: true }).count(), 0);
      await checkText(user, "SUCCEEDED");
      await checkText(user, "ttft_ms");
      const jobLink = user.getByRole("link", { name: /^Open job / });
      await jobLink.click();
      await user.getByRole("heading", { name: "Jobs and measured attempts", exact: true }).waitFor();
      await user.reload();
      await checkText(user, "Verified final output");
      await checkText(user, "reset events 1");
      await user.screenshot({ path: path.join(evidence, "job-reset.png"), fullPage: true });
      await user.goto(`${base}/cluster/chat`);
      checkpoint("real text assignment, interruption/retry, reset-aware SSE replay, query deep link and attempt timing");
    } else {
      if (workload === "image") await user.locator('img[alt="Authorized generated image"]').waitFor();
      else await user.locator("video").waitFor();
      await user.waitForFunction((kind) => kind === "image" ? [...document.querySelectorAll('img[alt="Authorized generated image"]')].some((image) => image.complete && image.naturalWidth > 0) : [...document.querySelectorAll("video")].some((video) => video.readyState >= 1 && video.videoWidth > 0), workload);
      const asset = await user.locator(workload === "image" ? 'img[alt="Authorized generated image"]' : "video").getAttribute("src");
      allow(404, asset);
      const denied = await api(operator, asset, undefined, "GET");
      assert.equal(denied.status, 404, "Non-owner operator must not obtain private media");
      await user.screenshot({ path: path.join(evidence, `chat-${workload}.png`), fullPage: true });
      checkpoint(`real ${workload} job settlement, authorized signed delivery/render and non-owner denial`);
    }
  }
  assert.ok(media.delivered.some((item) => item.endsWith(".png")) && media.delivered.some((item) => item.endsWith(".mp4")));
  await user.getByLabel(/^Workload/).selectOption("text");
  await user.getByLabel(/^Catalogue selector/).selectOption("cluster/fixture-text@1");
  await user.locator('textarea[name="prompt"]').fill("cancel-fixture");
  await user.getByRole("button", { name: "Submit job", exact: true }).click();
  await checkText(user, "Verified final output");
  await user.getByRole("button", { name: "Cancel job", exact: true }).click();
  await checkText(user, "CANCELLED");
  checkpoint("job cancel form receives a real fenced worker acknowledgement");

  await db.query("UPDATE cluster_sessions SET mfa_verified_at=now()-interval '6 minutes' WHERE user_id='admin:dashboard' AND revoked_at IS NULL");
  await admin.goto(`${base}/cluster/deployments?worker=PC01`);
  await admin.getByLabel(/^Action/).selectOption("RESUME");
  await admin.getByRole("checkbox").check();
  await admin.getByLabel(/^Action/).selectOption("DRAIN");
  assert.equal(await admin.getByRole("checkbox").isChecked(), false, "Changing the exact request clears review consent");
  await admin.getByLabel(/^Action/).selectOption("RESUME");
  await admin.getByRole("checkbox").check();
  allow(403, "/v1/admin/operations/confirm");
  await admin.getByRole("button", { name: "Request fresh MFA confirmation and deploy", exact: true }).click();
  await checkText(admin, "fresh actor-bound admin MFA");
  checkpoint("review form and real missing-MFA confirmation error");

  await admin.goto(`${base}/cluster/security`);
  await admin.getByLabel("Six-digit code").fill(totp(secret));
  await admin.getByRole("button", { name: "Verify MFA", exact: true }).click();
  await checkText(admin, "MFA verified for");
  await checkText(admin, "MFA enabled");
  checkpoint("real MFA refresh after assurance expiry, without reusing an accepted TOTP counter");

  workers[1].failOperation = true;
  await admin.goto(`${base}/cluster/deployments`);
  await admin.getByLabel(/^Action/).selectOption("RESUME");
  await admin.getByLabel(/^Target/).selectOption("group");
  await admin.getByLabel(/^LAN group/).selectOption("fixture-lan");
  await admin.getByRole("checkbox").check();
  await admin.getByRole("button", { name: "Request fresh MFA confirmation and deploy", exact: true }).click();
  await checkText(admin, "Deployment ");
  await until(async () => (await db.query("SELECT status FROM deployments ORDER BY created_at DESC LIMIT 1")).rows[0]?.status === "PAUSED", "real failed target pauses deployment");
  const deploymentId = (await db.query("SELECT id FROM deployments ORDER BY created_at DESC LIMIT 1")).rows[0].id;
  await admin.goto(`${base}/cluster/deployments?id=${deploymentId}`);
  await admin.getByRole("heading", { name: "Deployment details", exact: true }).waitFor();
  await checkText(admin, "PAUSED");
  const deploymentRoute = (id, action) => `/v1/admin/deployments/${encodeURIComponent(id)}/${action}`;
  await db.query("UPDATE cluster_sessions SET mfa_verified_at=now()-interval '6 minutes' WHERE user_id='admin:dashboard' AND revoked_at IS NULL");
  for (const action of ["cancel", "resume"]) {
    const route = `${deploymentRoute(deploymentId, action)}/confirm`;
    allow(403, route);
    await rejectedAction(admin, admin.getByRole("button", { name: action === "cancel" ? "Cancel with MFA confirmation" : "Resume with MFA confirmation", exact: true }), route, 403, { retainAcrossPolling: action === "resume" });
  }
  await db.query("UPDATE cluster_sessions SET mfa_verified_at=now() WHERE user_id='admin:dashboard' AND revoked_at IS NULL");
  checkpoint("cancel/resume confirmation failures retain visible errors; automatic refresh does not unmount controls");
  await admin.getByRole("button", { name: "Resume with MFA confirmation", exact: true }).click();
  await until(async () => (await db.query("SELECT status FROM deployments WHERE id=$1", [deploymentId])).rows[0]?.status === "FAILED", "resumed deployment finishes with the failed target retained");
  const resumedTargets = (await db.query("SELECT status FROM deployment_targets WHERE deployment_id=$1", [deploymentId])).rows;
  assert.equal(resumedTargets.filter((target) => target.status === "FAILED").length, 1);
  assert.equal(resumedTargets.filter((target) => target.status === "SUCCEEDED").length, 2);
  checkpoint("group/canary signed deployment, failure pause, query deep link and fresh-MFA resume preserving failed target");
  await admin.goto(`${base}/cluster/deployments`);
  await admin.getByLabel(/^Action/).selectOption("RESUME");
  await admin.getByLabel(/^Target/).selectOption("canary");
  await admin.getByLabel(/^Worker/).selectOption("PC02");
  await admin.getByLabel(/^Canary worker/).selectOption("PC01");
  await admin.getByRole("checkbox").check();
  await admin.getByRole("button", { name: "Request fresh MFA confirmation and deploy", exact: true }).click();
  await until(async () => (await db.query("SELECT status FROM deployments ORDER BY created_at DESC LIMIT 1")).rows[0]?.status === "SUCCEEDED", "explicit canary and target both finish");
  const canaryId = (await db.query("SELECT id FROM deployments ORDER BY created_at DESC LIMIT 1")).rows[0].id;
  assert.equal(Number((await db.query("SELECT count(*) FROM deployment_targets WHERE deployment_id=$1", [canaryId])).rows[0].count), 2);
  const canaryCard = admin.locator(".bg-surface").filter({ hasText: canaryId });
  for (const action of ["cancel", "resume"]) {
    const route = deploymentRoute(canaryId, action);
    allow(400, route);
    await rejectedAction(admin, canaryCard.getByRole("button", { name: action === "cancel" ? "Cancel with MFA confirmation" : "Resume with MFA confirmation", exact: true }), route, 400, { retainAcrossPolling: action === "resume" });
  }
  checkpoint("terminal deployment cancel/resume control failures retain visible errors after fresh confirmation");
  checkpoint("explicit distinct worker and canary are both included and complete");
  workers.forEach((worker) => { worker.holdOperations = true; });
  await admin.goto(`${base}/cluster/deployments`);
  await admin.getByLabel(/^Action/).selectOption("RESUME");
  await admin.getByLabel(/^Target/).selectOption("all");
  await admin.getByRole("checkbox").check();
  await admin.getByRole("button", { name: "Request fresh MFA confirmation and deploy", exact: true }).click();
  await until(async () => Number((await db.query("SELECT count(*) FROM deployments")).rows[0].count) === 3, "all-worker deployment created");
  const cancelId = (await db.query("SELECT id FROM deployments ORDER BY created_at DESC LIMIT 1")).rows[0].id;
  await admin.goto(`${base}/cluster/deployments?id=${cancelId}`);
  await admin.getByRole("button", { name: "Cancel with MFA confirmation", exact: true }).click();
  await checkText(admin, "CANCELLED");
  checkpoint("all-worker reviewed deployment and fresh-MFA cancellation");

  await admin.goto(`${base}/dashboard/profile`);
  await admin.getByRole("heading", { name: /Local Mode|Server \/ Container Mode/ }).waitFor();
  const settings = await api(admin, "/api/settings", { stripRequestUser: true }, "PATCH");
  assert.equal(settings.status, 200, JSON.stringify(settings.data));
  const provider = await api(admin, "/api/providers", { provider: "openai-compatible", name: "Local disabled fixture", apiKey: "fixture-unused", isActive: false, baseUrl: "http://127.0.0.1:9/v1" });
  assert.equal(provider.status, 201, JSON.stringify(provider.data));
  checkpoint("legacy admin profile and real cookie settings/provider mutations with CSRF");
  await admin.screenshot({ path: path.join(evidence, "profile.png"), fullPage: true });

  await admin.goto(`${base}/cluster/audit`);
  await admin.getByRole("heading", { name: "Security audit", exact: true }).waitFor();
  await checkText(admin, "mfa");
  const users = await api(admin, "/api/admin/users", undefined, "GET");
  const ordinary = users.data.users.find((entry) => entry.email === "user@fixture.invalid");
  assert.ok(ordinary);
  const disabled = await api(admin, `/api/admin/users/${ordinary.id}`, {}, "DELETE");
  assert.equal(disabled.status, 200);
  allow(401, "/api/cluster/models");
  allow(401, "/api/cluster/auth/session");
  await user.goto(`${base}/cluster/chat`);
  await checkText(user, "Your session has expired or was revoked. Sign in again.");
  checkpoint("audit read and disabled persisted session fails closed");
  await admin.goto(`${base}/cluster/security`);
  await admin.getByRole("button", { name: "Disable MFA and revoke all sessions", exact: true }).click();
  await admin.waitForURL(`${base}/login`);
  assert.equal((await db.query("SELECT mfa_enabled FROM users WHERE id='admin:dashboard'")).rows[0].mfa_enabled, false);
  checkpoint("MFA disable form revokes sessions and returns to sign-in");
  await login(admin);
  await admin.goto(`${base}/dashboard/profile`);
  await admin.getByRole("button", { name: /Log ?out|Sign out/i }).first().click();
  await admin.waitForURL(`${base}/login`);
  checkpoint("legacy profile logout revokes session");
  assert.deepEqual(faults, [], "Unexpected browser, HTTP or asset failures");
  fs.writeFileSync(path.join(evidence, "result.json"), JSON.stringify({ status: "passed", unexpectedFailures: faults, telegram: "loopback Bot API fixture; not live Telegram", checks: "Telegram-setup/CSRF/RBAC/roles/quotas/signed-models/WS/fleet/jobs/SSE-reset/media/MFA/deployment-pause-resume-cancel/legacy/revoked-session" }, null, 2));
  checkpoint("zero hydration/page/HTTP/request failures");
} catch (error) {
  let deployments = [], targets = [];
  if (db) {
    deployments = (await db.query("SELECT id,status,action,canary_worker_id,failure_threshold FROM deployments").catch(() => ({ rows: [] }))).rows;
    targets = (await db.query("SELECT deployment_id,worker_id,status,seq_high_water,error_message FROM deployment_targets").catch(() => ({ rows: [] }))).rows;
  }
  if (browser) for (const [index, context] of browser.contexts().entries()) for (const page of context.pages()) {
    if (!page.url().includes("/security")) await page.screenshot({ path: path.join(evidence, `failure-context-${index}.png`), fullPage: true }).catch(() => {});
  }
  fs.writeFileSync(path.join(evidence, "failure.json"), JSON.stringify({ message: error.message, stack: error.stack, unexpectedFailures: faults, deployments, targets }, null, 2));
  throw error;
} finally {
  workers.forEach((worker) => worker.close());
  if (browser) await browser.close();
  if (server && server.exitCode === null) {
    server.kill("SIGTERM");
    await Promise.race([new Promise((resolve) => server.once("exit", resolve)), delay(5000)]);
    if (server.exitCode === null) server.kill("SIGKILL");
  }
  if (db) await db.end();
  await adminDb.query(`DROP DATABASE IF EXISTS "${database}" WITH (FORCE)`).catch(() => {});
  await adminDb.end().catch(() => {});
  if (media) await media.close();
  if (telegram) await telegram.close();
  fs.rmSync(temporary, { recursive: true, force: true });
}
