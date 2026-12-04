import test from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, writeFile, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { existsSync } from "node:fs";
import net from "node:net";
import { randomBytes } from "node:crypto";

const launcher = fileURLToPath(new URL("../scripts/native-launcher.mjs", import.meta.url));

async function launchFixture(context, source, args = []) {
  const root = await mkdtemp(join(tmpdir(), "forest-launcher-"));
  const script = join(root, "child.mjs");
  await writeFile(script, source);
  const wrapper = spawn(process.execPath, ["--input-type=module", "-e", `import { launchNative } from ${JSON.stringify(launcher)}; launchNative(process.execPath, ${JSON.stringify([script, root, ...args])});`], { stdio: ["ignore", "pipe", "pipe"] });
  let output = "";
  wrapper.stdout.on("data", (chunk) => { output += chunk; });
  const exited = once(wrapper, "exit");
  context.after(async () => {
    wrapper.kill("SIGKILL");
    const pid = Number(await readFile(join(root, "pid"), "utf8").catch(() => "0"));
    if (pid) { try { process.kill(pid, "SIGKILL"); } catch {} }
    await rm(root, { recursive: true, force: true });
  });
  return { wrapper, exited, root, output: () => output };
}

for (const signal of ["SIGTERM", "SIGINT"]) {
  test(`launcher forwards ${signal} and waits for real child cleanup`, { skip: process.platform === "win32", timeout: 10000 }, async (context) => {
    const fixture = await launchFixture(context, `
      import { writeFileSync } from "node:fs";
      const root = process.argv[2];
      writeFileSync(root + "/pid", String(process.pid));
      process.on(${JSON.stringify(signal)}, () => setTimeout(() => { writeFileSync(root + "/stopped", ${JSON.stringify(signal)}); process.exit(23); }, 200));
      console.log("ready");
      setInterval(() => {}, 1000);
    `);
    await new Promise((resolve) => {
      const ready = (chunk) => {
        if (!String(chunk).includes("ready")) return;
        fixture.wrapper.stdout.removeListener("data", ready);
        resolve();
      };
      fixture.wrapper.stdout.on("data", ready);
    });
    fixture.wrapper.kill(signal);
    const [code, exitSignal] = await fixture.exited;
    assert.equal(exitSignal, null);
    assert.equal(code, 23);
    assert.equal(await readFile(join(fixture.root, "stopped"), "utf8"), signal);
    const childPid = Number(await readFile(join(fixture.root, "pid"), "utf8"));
    assert.throws(() => process.kill(childPid, 0), { code: "ESRCH" });
  });
}

test("launcher preserves argument and normal exit status", { timeout: 10000 }, async (context) => {
  const fixture = await launchFixture(context, `console.log(JSON.stringify(process.argv.slice(3))); process.exit(17);`, ["serve", "space argument", "--literal=value"]);
  assert.deepEqual(await fixture.exited, [17, null]);
  assert.deepEqual(JSON.parse(fixture.output()), ["serve", "space argument", "--literal=value"]);
});

const native = fileURLToPath(new URL("../rust/app/target/release/9r", import.meta.url));
test("signalling only the launcher PID stops the actual native health server", { skip: process.platform !== "linux" || !existsSync(native), timeout: 20000 }, async (context) => {
  const root = await mkdtemp(join(tmpdir(), "forest-native-launcher-"));
  const portServer = net.createServer();
  await new Promise((resolve) => portServer.listen(0, "127.0.0.1", resolve));
  const port = portServer.address().port;
  await new Promise((resolve) => portServer.close(resolve));
  const wrapper = spawn(process.execPath, [fileURLToPath(new URL("../scripts/start-native.mjs", import.meta.url)), "run"], {
    cwd: root,
    detached: true,
    env: { PATH: process.env.PATH, HOME: root, DATA_DIR: root, DATABASE_URL: "", POSTGRES_URL: "", HOST: "127.0.0.1", PORT: String(port), NO_NODE: "1", STANDALONE: "1", JWT_SECRET: randomBytes(48).toString("hex"), "INITIAL_PASSWORD": randomBytes(32).toString("hex"), TELEGRAM_BOT_TOKEN: "", TELEGRAM_WEBHOOK_URL: "", TELEGRAM_ADMIN_IDS: "", RUST_LOG: "error" },
    stdio: "ignore",
  });
  const exited = once(wrapper, "exit");
  context.after(async () => {
    try { process.kill(-wrapper.pid, "SIGKILL"); } catch {}
    await rm(root, { recursive: true, force: true });
  });
  const health = `http://127.0.0.1:${port}/health`;
  let ready = false;
  for (let attempt = 0; attempt < 100; attempt++) {
    assert.equal(wrapper.exitCode, null);
    try { ready = (await fetch(health, { signal: AbortSignal.timeout(200) })).status === 200; } catch {}
    if (ready) break;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  assert.ok(ready, "native health server must be running before termination");
  const nativePid = Number((await readFile(`/proc/${wrapper.pid}/task/${wrapper.pid}/children`, "utf8")).trim());
  assert.ok(nativePid > 0);
  wrapper.kill("SIGTERM");
  assert.deepEqual(await exited, [0, null]);
  assert.throws(() => process.kill(nativePid, 0), { code: "ESRCH" });
  await assert.rejects(fetch(health, { signal: AbortSignal.timeout(500) }));
});
