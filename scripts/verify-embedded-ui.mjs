import fs from "node:fs";
import path from "node:path";
import { createHash } from "node:crypto";
import { fileURLToPath } from "node:url";
import { isPrerenderedAppFile } from "./embedded-app-files.mjs";

const projectRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const uiDir = path.join(projectRoot, "rust", "app", "ui");
const nextDir = path.join(projectRoot, ".next");
const manifestPath = path.join(uiDir, "embedded-assets.json");
const manifest = JSON.parse(fs.readFileSync(manifestPath, "utf8"));

function digest(bytes) {
  return createHash("sha256").update(bytes).digest("hex");
}

if (manifest.format !== "forest-embedded-ui-v1") throw new Error("Unknown embedded asset manifest format");
if (fs.readFileSync(path.join(nextDir, "BUILD_ID"), "utf8").trim() !== manifest.source_build_id) {
  throw new Error("Embedded assets were not built from the current Next build ID");
}

for (const file of manifest.files) {
  const fromApp = file.source.startsWith(".next/server/app/");
  if (fromApp && !isPrerenderedAppFile(file.source)) {
    throw new Error(`Non-prerendered Next server artifact entered the embedded UI: ${file.source}`);
  }
  const sourcePath = path.resolve(projectRoot, file.source);
  const destinationPath = path.resolve(uiDir, file.destination);
  const sourceBytes = fs.readFileSync(sourcePath);
  const embeddedBytes = fs.readFileSync(destinationPath);
  if (sourceBytes.length !== file.bytes || embeddedBytes.length !== file.bytes || digest(sourceBytes) !== file.sha256 || digest(embeddedBytes) !== file.sha256) {
    throw new Error(`Embedded asset differs from current build output: ${file.destination}`);
  }
}

const mapped = new Set([...manifest.files.map((file) => file.destination), "embedded-assets.json"]);
function verifyInventory(directory) {
  for (const entry of fs.readdirSync(directory, { withFileTypes: true })) {
    const full = path.join(directory, entry.name);
    if (entry.isDirectory()) verifyInventory(full);
    else {
      const relative = path.relative(uiDir, full).split(path.sep).join("/");
      if (!entry.isFile() || !mapped.has(relative)) throw new Error(`Unmapped embedded artifact: ${relative}`);
    }
  }
}
verifyInventory(uiDir);

const referenced = new Set();
for (const route of manifest.routes) {
  const htmlPath = path.join(uiDir, route.html);
  const rscPath = path.join(uiDir, route.rsc);
  if (!fs.existsSync(htmlPath) || !fs.existsSync(rscPath)) throw new Error(`Missing embedded route HTML/RSC: ${route.html}`);
  const html = fs.readFileSync(htmlPath, "utf8");
  for (const match of html.matchAll(/(?:src|href)=["']([^"']+)["']/g)) {
    const value = match[1].replaceAll("&amp;", "&");
    if (!value.startsWith("/_next/static/") || !/\.(?:js|css)(?:\?|$)/.test(value)) continue;
    referenced.add(decodeURIComponent(value.split("?")[0].slice(1)));
  }
}

const expected = [...referenced].sort();
const recorded = [...manifest.referenced_scripts_and_styles].sort();
if (JSON.stringify(expected) !== JSON.stringify(recorded)) throw new Error("Manifest script/style references differ from cluster route HTML");
for (const asset of recorded) if (!fs.existsSync(path.join(uiDir, asset))) throw new Error(`Missing referenced script/style: ${asset}`);

console.log(`Verified build ${manifest.source_build_id}: ${manifest.files.length} source-to-embedded hashes, ${manifest.routes.length} HTML/RSC routes, ${recorded.length} referenced scripts/styles.`);
