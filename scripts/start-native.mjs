import { existsSync } from "node:fs";
import { launchNative } from "./native-launcher.mjs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const projectRoot = join(dirname(fileURLToPath(import.meta.url)), "..");
const executable = join(
  projectRoot,
  "rust",
  "app",
  "target",
  "release",
  process.platform === "win32" ? "9r.exe" : "9r",
);

if (!existsSync(executable)) {
  console.error(`Native 9r binary is missing at ${executable}; build it with ./build.sh first.`);
  process.exitCode = 1;
} else {
  launchNative(executable, process.argv.slice(2));
}
