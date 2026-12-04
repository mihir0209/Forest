import { spawn } from "node:child_process";

export function launchNative(executable, args) {
  const child = spawn(executable, args, { env: process.env, stdio: "inherit" });
  let stopping = false;
  let termination;
  let failed = false;
  const stop = (signal) => {
    if (stopping || child.exitCode !== null || child.signalCode !== null) return;
    stopping = true;
    if (process.platform === "win32") {
      termination = new Promise((resolve) => {
        const killer = spawn("taskkill.exe", ["/PID", String(child.pid), "/T", "/F"], { stdio: "ignore", windowsHide: true });
        killer.once("error", () => {
          console.error("Unable to stop the native process tree with taskkill.exe");
          failed = true;
          child.kill();
          resolve();
        });
        killer.once("close", (code) => {
          if (code !== 0 && child.exitCode === null && child.signalCode === null) {
            console.error("Native process tree termination failed");
            failed = true;
            child.kill();
          }
          resolve();
        });
      });
    } else {
      child.kill(signal);
    }
  };
  const interrupt = () => stop("SIGINT");
  const terminate = () => stop("SIGTERM");
  process.on("SIGINT", interrupt);
  process.on("SIGTERM", terminate);
  child.once("error", (error) => {
    console.error(`Unable to start native 9r at ${executable}: ${error.message}`);
    failed = true;
  });
  child.once("close", async (code, signal) => {
    await termination;
    process.removeListener("SIGINT", interrupt);
    process.removeListener("SIGTERM", terminate);
    if (signal) console.error(`Native 9r exited after signal ${signal}`);
    process.exitCode = failed || signal ? 1 : (code ?? 1);
  });
  return child;
}
