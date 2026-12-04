import { randomUUID } from "node:crypto";
import { existsSync, readFileSync, renameSync, unlinkSync, writeFileSync } from "node:fs";
import { resolve } from "node:path";
import { createReleaseManifest } from "./release-manifest.mjs";

function main() {
  const [binaryPath, manifestPath, signaturePath, ...extra] = process.argv.slice(2);
  if (!binaryPath || !manifestPath || !signaturePath || extra.length) {
    throw new Error("Usage: node scripts/create-release-manifest.mjs <9r-windows-x64.exe> <release.json> <release.json.sig>");
  }
  const privateKeyPem = process.env.RELEASE_ED25519_PRIVATE_KEY;
  if (!privateKeyPem) {
    throw new Error("RELEASE_ED25519_PRIVATE_KEY is required; refusing to create an unsigned worker release");
  }
  const manifestOutput = resolve(manifestPath);
  const signatureOutput = resolve(signaturePath);
  if (existsSync(manifestOutput) || existsSync(signatureOutput)) {
    throw new Error("Release manifest output already exists; use an empty staging directory");
  }
  const { manifest, signature } = createReleaseManifest(readFileSync(binaryPath), privateKeyPem);
  const id = randomUUID();
  const manifestTemporary = `${manifestOutput}.${id}.tmp`;
  const signatureTemporary = `${signatureOutput}.${id}.tmp`;
  try {
    writeFileSync(manifestTemporary, manifest, { flag: "wx", mode: 0o600 });
    writeFileSync(signatureTemporary, signature, { flag: "wx", mode: 0o600 });
    renameSync(manifestTemporary, manifestOutput);
    renameSync(signatureTemporary, signatureOutput);
  } catch (error) {
    for (const path of [manifestTemporary, signatureTemporary, manifestOutput, signatureOutput]) {
      try { unlinkSync(path); } catch {}
    }
    throw error;
  }
  console.log(`Signed ${binaryPath} into ${manifestOutput} and ${signatureOutput} (${signature.length}-byte Ed25519 signature)`);
}

try {
  main();
} catch (error) {
  console.error(error.message);
  process.exitCode = 1;
}
