import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
const YAML = require("yaml");

test("release workflow retains Windows executable and signs exact worker metadata before publishing", () => {
  const workflow = readFileSync(new URL("../.github/workflows/release.yml", import.meta.url), "utf8");
  assert.match(workflow, /artifact_name: 9r-windows-x64\.exe/);
  assert.match(workflow, /target: x86_64-pc-windows-msvc/);
  assert.ok(workflow.includes("RELEASE_ED25519_PRIVATE_KEY: ${{ secrets.RELEASE_ED25519_PRIVATE_KEY }}"));
  assert.ok(workflow.includes("node scripts/create-release-manifest.mjs release-assets/9r-windows-x64.exe release-assets/release.json release-assets/release.json.sig"));
  const config = YAML.parse(workflow);
  const matrix = config.jobs.build.strategy.matrix.include;
  assert.deepEqual(matrix.filter((entry) => entry.target.endsWith("apple-darwin")), [
    { target: "x86_64-apple-darwin", os: "macos-15-intel", artifact_name: "9r-darwin-x64", use_cross_action: false },
    { target: "aarch64-apple-darwin", os: "macos-15", artifact_name: "9r-darwin-arm64", use_cross_action: false },
  ]);
  const steps = config.jobs.release.steps;
  const signingIndex = steps.findIndex((step) => step.name === "Create signed Windows worker release metadata");
  const publishIndex = steps.findIndex((step) => step.uses === "softprops/action-gh-release@v2");
  assert.ok(signingIndex >= 0 && publishIndex > signingIndex, "signing must complete before publication");
  assert.ok(workflow.includes("release-assets/release.json\n            release-assets/release.json.sig"));
});
