import fs from "node:fs";
import path from "node:path";

export function isPrerenderedAppFile(relativePath) {
  const parts = relativePath.split(/[\\/]/);
  if (parts.some((part) => part === "api" || part.endsWith(".segments"))) return false;
  return relativePath.endsWith(".html") || relativePath.endsWith(".rsc");
}

export function copyPrerenderedApp(source, destination, copyFile) {
  if (!fs.existsSync(source)) return;
  for (const entry of fs.readdirSync(source, { withFileTypes: true })) {
    const sourcePath = path.join(source, entry.name);
    const destinationPath = path.join(destination, entry.name);
    if (entry.isDirectory()) {
      if (entry.name === "api" || entry.name.endsWith(".segments")) continue;
      copyPrerenderedApp(sourcePath, destinationPath, copyFile);
    } else if (entry.isFile() && isPrerenderedAppFile(entry.name)) {
      copyFile(sourcePath, destinationPath);
    }
  }
}
