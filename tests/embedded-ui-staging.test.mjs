import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { spawnSync } from "node:child_process";
import test from "node:test";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
test("complete UI swaps only after validation; failed staging retains the last complete build", (t) => {
  const fixture = fs.mkdtempSync(path.join(os.tmpdir(), "forest-stage-test-"));
  t.after(() => fs.rmSync(fixture, { recursive: true, force: true }));
  const write = (name, content) => {
    const full = path.join(fixture, name);
    fs.mkdirSync(path.dirname(full), { recursive: true });
    fs.writeFileSync(full, content);
  };
  for (const script of ["build-embedded-ui.mjs", "verify-embedded-ui.mjs", "embedded-app-files.mjs"]) write(`scripts/${script}`, fs.readFileSync(path.join(root, "scripts", script)));
  const routes = ["cluster", ...["chat", "jobs", "security", "models", "deployments", "users", "audit"].map((route) => `cluster/${route}`), ...Array.from({ length: 14 }, (_, index) => `cluster/workers/PC${String(index + 1).padStart(2, "0")}`)];
  for (const route of routes) {
    write(`.next/server/app/${route}.html`, '<html><script src="/_next/static/app.js"></script><link href="/_next/static/app.css" rel="stylesheet"></html>');
    write(`.next/server/app/${route}.rsc`, "route fixture");
  }
  write(".next/server/app/cluster/page.js", "server-only authority must not be copied");
  write(".next/static/app.js", "browser fixture");
  write(".next/static/app.css", "body {} ");
  write(".next/BUILD_ID", "fixture-build");
  write("rust/app/ui/prior.txt", "old complete build");
  const run = (script) => spawnSync(process.execPath, [path.join(fixture, "scripts", script)], { encoding: "utf8" });
  const staged = run("build-embedded-ui.mjs");
  assert.equal(staged.status, 0, staged.stderr);
  assert.equal(fs.existsSync(path.join(fixture, "rust/app/ui/prior.txt")), false);
  assert.equal(fs.existsSync(path.join(fixture, "rust/app/ui/cluster/page.js")), false);
  assert.equal(run("verify-embedded-ui.mjs").status, 0);
  const manifest = fs.readFileSync(path.join(fixture, "rust/app/ui/embedded-assets.json"));
  fs.rmSync(path.join(fixture, ".next/server/app/cluster/chat.rsc"));
  const failed = run("build-embedded-ui.mjs");
  assert.equal(failed.status, 1);
  assert.match(failed.stderr, /Required cluster HTML\/RSC routes are missing/);
  assert.deepEqual(fs.readFileSync(path.join(fixture, "rust/app/ui/embedded-assets.json")), manifest);
  assert.equal(fs.readFileSync(path.join(fixture, "rust/app/ui/cluster/chat.rsc"), "utf8"), "route fixture");
  assert.equal(fs.readdirSync(path.join(fixture, "rust/app")).some((name) => name.includes(".staging-")), false);
  write("rust/app/ui/cluster/rogue.js", "server authority");
  // Restore the source so failure is specifically the unmapped artifact.
  write(".next/server/app/cluster/chat.rsc", "route fixture");
  const rogue = run("verify-embedded-ui.mjs");
  assert.equal(rogue.status, 1);
  assert.match(rogue.stderr, /Unmapped embedded artifact/);
});
