import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { copyPrerenderedApp, isPrerenderedAppFile } from "../scripts/embedded-app-files.mjs";

test("embedded app copier includes prerendered routes and rejects server-only artifacts", (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "forest-embedded-app-"));
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));
  const source = path.join(root, "app");
  const destination = path.join(root, "out");
  const files = [
    "cluster.html", "cluster.rsc", "cluster/page.js", "cluster/page.js.nft.json",
    "cluster/page.js.map", "cluster/page.meta", "cluster.segments/page.js",
    "api/cluster/models/route.js", "api/cluster/models/route.js.nft.json",
  ];
  for (const file of files) {
    const full = path.join(source, file);
    fs.mkdirSync(path.dirname(full), { recursive: true });
    fs.writeFileSync(full, "fixture");
  }
  const copied = [];
  copyPrerenderedApp(source, destination, (from, to) => {
    fs.mkdirSync(path.dirname(to), { recursive: true });
    fs.copyFileSync(from, to);
    copied.push(path.relative(destination, to).split(path.sep).join("/"));
  });
  assert.deepEqual(copied.sort(), ["cluster.html", "cluster.rsc"]);
  for (const forbidden of files.slice(2)) assert.equal(isPrerenderedAppFile(forbidden), false);
  assert.equal(fs.existsSync(path.join(destination, "cluster/page.js")), false);
  assert.equal(fs.existsSync(path.join(destination, "api")), false);
});
