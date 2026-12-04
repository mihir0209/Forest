import { existsSync } from "node:fs";
import { spawn } from "node:child_process";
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
  const child = spawn(executable, process.argv.slice(2), { env: process.env, stdio: "inherit" });
  child.once("error", (error) => {
    console.error(`Unable to start native 9r at ${executable}: ${error.message}`);
    process.exitCode = 1;
  });
  child.once("exit", (code, signal) => {
    if (signal) {
      console.error(`Native 9r exited after signal ${signal}`);
      process.exitCode = 1;
    } else {
      process.exitCode = code ?? 1;
    }
  });
}
