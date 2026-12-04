import fs from "node:fs";
import path from "node:path";
import { createHash } from "node:crypto";
import { fileURLToPath } from "node:url";
import { copyPrerenderedApp } from "./embedded-app-files.mjs";

const projectRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const nextDir = path.join(projectRoot, ".next");
const publicDir = path.join(projectRoot, "public");
const targetDir = path.join(projectRoot, "rust", "app", "ui");
const stageDir = `${targetDir}.staging-${process.pid}`;
const backupPrefix = `${targetDir}.previous-`;
const manifestName = "embedded-assets.json";
const pageRoutes = [
  "cluster.html",
  "cluster/chat.html",
  "cluster/jobs.html",
  "cluster/security.html",
  "cluster/models.html",
  "cluster/deployments.html",
  "cluster/users.html",
  "cluster/audit.html",
  ...Array.from({ length: 14 }, (_, index) => `cluster/workers/PC${String(index + 1).padStart(2, "0")}.html`),
];
const copied = new Map();
let backupDir;

function hash(bytes) {
  return createHash("sha256").update(bytes).digest("hex");
}

function relative(value) {
  return path.relative(projectRoot, value).split(path.sep).join("/");
}

function stagedRelative(value) {
  return path.relative(stageDir, value).split(path.sep).join("/");
}

function record(source, destination) {
  const bytes = fs.readFileSync(destination);
  copied.set(stagedRelative(destination), {
    source: relative(source),
    destination: stagedRelative(destination),
    bytes: bytes.length,
    sha256: hash(bytes),
  });
}

function copyFile(source, destination, sourceAlias = source) {
  fs.mkdirSync(path.dirname(destination), { recursive: true });
  fs.copyFileSync(source, destination);
  record(sourceAlias, destination);
}

function copyTree(source, destination, sourceAlias = source) {
  if (!fs.existsSync(source)) return;
  fs.mkdirSync(destination, { recursive: true });
  for (const entry of fs.readdirSync(source, { withFileTypes: true })) {
    const sourcePath = path.join(source, entry.name);
    const destinationPath = path.join(destination, entry.name);
    const aliasPath = path.join(sourceAlias, entry.name);
    if (entry.isDirectory()) copyTree(sourcePath, destinationPath, aliasPath);
    else if (entry.isFile()) copyFile(sourcePath, destinationPath, aliasPath);
  }
}

function copyMirroredTree(source, destination) {
  fs.mkdirSync(destination, { recursive: true });
  for (const entry of fs.readdirSync(source, { withFileTypes: true })) {
    const sourcePath = path.join(source, entry.name);
    const destinationPath = path.join(destination, entry.name);
    if (entry.isDirectory()) copyMirroredTree(sourcePath, destinationPath);
    else if (entry.isFile()) {
      const original = copied.get(stagedRelative(sourcePath))?.source;
      copyFile(sourcePath, destinationPath, original ? path.resolve(projectRoot, original) : sourcePath);
    }
  }
}

function mirrorBracketPaths(directory) {
  for (const entry of fs.readdirSync(directory, { withFileTypes: true })) {
    const source = path.join(directory, entry.name);
    if (entry.isDirectory()) {
      mirrorBracketPaths(source);
      if (entry.name.includes("[") || entry.name.includes("]")) {
        const encodedName = entry.name.replaceAll("[", "%5B").replaceAll("]", "%5D");
        const encoded = path.join(directory, encodedName);
        if (!fs.existsSync(encoded)) {
          copyMirroredTree(source, encoded);
        }
      }
    } else if (entry.isFile() && (entry.name.includes("[") || entry.name.includes("]"))) {
      const encodedName = entry.name.replaceAll("[", "%5B").replaceAll("]", "%5D");
      const encoded = path.join(directory, encodedName);
      if (!fs.existsSync(encoded)) {
        const original = copied.get(stagedRelative(source))?.source;
        copyFile(source, encoded, original ? path.resolve(projectRoot, original) : source);
      }
    }
  }
}

function validateStagedUi() {
  const missing = pageRoutes.filter((route) => !fs.existsSync(path.join(stageDir, route)) || !fs.existsSync(path.join(stageDir, route.replace(/\.html$/, ".rsc"))));
  if (missing.length) throw new Error(`Required cluster HTML/RSC routes are missing: ${missing.join(", ")}`);

  const referenced = new Set();
  for (const route of pageRoutes) {
    const html = fs.readFileSync(path.join(stageDir, route), "utf8");
    for (const match of html.matchAll(/(?:src|href)=["']([^"']+)["']/g)) {
      const value = match[1].replaceAll("&amp;", "&");
      if (!value.startsWith("/_next/static/") || !/\.(?:js|css)(?:\?|$)/.test(value)) continue;
      referenced.add(decodeURIComponent(value.split("?")[0].slice(1)));
    }
  }
  const missingAssets = [...referenced].filter((asset) => !fs.existsSync(path.join(stageDir, asset)));
  if (!referenced.size || missingAssets.length) {
    throw new Error(`Cluster route script/style validation failed (${referenced.size} references, missing: ${missingAssets.join(", ")})`);
  }

  const map = [...copied.values()].sort((left, right) => left.destination.localeCompare(right.destination));
  const sourceBuildId = fs.readFileSync(path.join(nextDir, "BUILD_ID"), "utf8").trim();
  const manifest = {
    format: "forest-embedded-ui-v1",
    source_build_id: sourceBuildId,
    routes: pageRoutes.map((html) => ({ html, rsc: html.replace(/\.html$/, ".rsc") })),
    referenced_scripts_and_styles: [...referenced].sort(),
    files: map,
  };
  fs.writeFileSync(path.join(stageDir, manifestName), `${JSON.stringify(manifest, null, 2)}\n`);
  return manifest;
}

function recoverPreviousUi() {
  if (fs.existsSync(targetDir)) return;
  const backups = fs.readdirSync(path.dirname(targetDir)).filter((name) => name.startsWith(path.basename(backupPrefix))).sort().reverse();
  if (backups.length) fs.renameSync(path.join(path.dirname(targetDir), backups[0]), targetDir);
}

function handleSignal(signal) {
  try {
    if (!fs.existsSync(targetDir) && backupDir && fs.existsSync(backupDir)) fs.renameSync(backupDir, targetDir);
    if (fs.existsSync(stageDir)) fs.rmSync(stageDir, { recursive: true, force: true });
  } finally {
    process.exit(128 + (signal === "SIGINT" ? 2 : 15));
  }
}

process.once("SIGINT", handleSignal);
process.once("SIGTERM", handleSignal);

try {
  if (!fs.existsSync(path.join(nextDir, "server", "app")) || !fs.existsSync(path.join(nextDir, "BUILD_ID"))) {
    throw new Error("Next build output is missing; run npm run build first.");
  }
  recoverPreviousUi();
  fs.rmSync(stageDir, { recursive: true, force: true });
  fs.mkdirSync(stageDir, { recursive: true });

  if (fs.existsSync(publicDir)) copyTree(publicDir, stageDir);
  copyTree(path.join(nextDir, "static"), path.join(stageDir, "_next", "static"));
  copyPrerenderedApp(path.join(nextDir, "server", "app"), stageDir, (source, destination) => {
    const appRoot = path.join(nextDir, "server", "app");
    const alias = path.relative(appRoot, source).split(path.sep).join("/");
    copyFile(source, destination, path.join(nextDir, "server", "app", alias));
  });

  const indexHtml = path.join(stageDir, "index.html");
  const dashboardHtml = path.join(stageDir, "dashboard.html");
  if (!fs.existsSync(indexHtml) && fs.existsSync(dashboardHtml)) copyFile(dashboardHtml, indexHtml, path.join(nextDir, "server", "app", "dashboard.html"));
  mirrorBracketPaths(stageDir);
  const manifest = validateStagedUi();

  backupDir = `${backupPrefix}${Date.now()}-${process.pid}`;
  if (fs.existsSync(targetDir)) fs.renameSync(targetDir, backupDir);
  try {
    fs.renameSync(stageDir, targetDir);
  } catch (error) {
    if (!fs.existsSync(targetDir) && fs.existsSync(backupDir)) fs.renameSync(backupDir, targetDir);
    throw error;
  }
  if (fs.existsSync(backupDir)) fs.rmSync(backupDir, { recursive: true, force: true });
  console.log(`Embedded ${manifest.files.length} verified assets from Next build ${manifest.source_build_id}; ${manifest.routes.length} cluster routes and ${manifest.referenced_scripts_and_styles.length} referenced scripts/styles validated.`);
} catch (error) {
  if (!fs.existsSync(targetDir) && backupDir && fs.existsSync(backupDir)) fs.renameSync(backupDir, targetDir);
  if (fs.existsSync(stageDir)) fs.rmSync(stageDir, { recursive: true, force: true });
  console.error(error.message);
  process.exitCode = 1;
}
