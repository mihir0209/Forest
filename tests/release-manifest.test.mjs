import test from "node:test";
import assert from "node:assert/strict";
import { generateKeyPairSync, sign } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { spawnSync } from "node:child_process";
import { createReleaseManifest, verifyReleaseManifest } from "../scripts/release-manifest.mjs";

function keys() {
  return generateKeyPairSync("ed25519", {
    privateKeyEncoding: { format: "pem", type: "pkcs8" },
    publicKeyEncoding: { format: "pem", type: "spki" },
  });
}

function signManifest(value, privateKey) {
  const manifest = Buffer.from(JSON.stringify(value), "utf8");
  return { manifest, signature: sign(null, manifest, privateKey) };
}

test("release manifest preserves exact bytes and interoperates with OpenSSL detached Ed25519", (t) => {
  const directory = mkdtempSync(join(tmpdir(), "forest-release-signature-"));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const pair = keys();
  const binary = Buffer.from("synthetic Windows release bytes\0", "utf8");
  const { manifest, signature } = createReleaseManifest(binary, pair.privateKey);
  const parsed = JSON.parse(manifest.toString("utf8"));
  assert.deepEqual(parsed, {
    format: "forest-release-v1",
    filename: "9r-windows-x64.exe",
    sha256: "c174cb28528d861324af841ed74001c84cdb981d61d0a65bc1363f1e39a1a071",
    bytes: binary.length,
  });
  assert.equal(signature.length, 64);
  assert.equal(manifest.toString("utf8"), JSON.stringify(parsed));
  assert.deepEqual(verifyReleaseManifest({ manifest, signature, publicKeyPem: pair.publicKey, binary }), parsed);

  const manifestPath = join(directory, "release.json");
  const signaturePath = join(directory, "release.json.sig");
  const publicKeyPath = join(directory, "release-public.pem");
  writeFileSync(manifestPath, manifest);
  writeFileSync(signaturePath, signature);
  writeFileSync(publicKeyPath, pair.publicKey);
  const openssl = spawnSync("openssl", [
    "pkeyutl", "-verify", "-pubin", "-inkey", publicKeyPath,
    "-rawin", "-in", manifestPath, "-sigfile", signaturePath,
  ], { encoding: "utf8" });
  assert.equal(openssl.status, 0, `${openssl.stdout}\n${openssl.stderr}`);
});

test("modified manifest bytes and a different trusted key are rejected", () => {
  const first = keys();
  const second = keys();
  const binary = Buffer.from("release image");
  const original = createReleaseManifest(binary, first.privateKey);
  const tampered = Buffer.from(original.manifest);
  tampered[tampered.length - 2] ^= 1;
  assert.throws(() => verifyReleaseManifest({
    manifest: tampered, signature: original.signature, publicKeyPem: first.publicKey, binary,
  }), /signature verification failed/);
  assert.throws(() => verifyReleaseManifest({
    manifest: original.manifest, signature: original.signature, publicKeyPem: second.publicKey, binary,
  }), /signature verification failed/);
  assert.throws(() => verifyReleaseManifest({
    ...original, publicKeyPem: first.publicKey, binary: Buffer.from("changed image"),
  }), /length or SHA-256 does not match/);
});

test("release CLI produces the exact signed manifest and refuses existing outputs", (t) => {
  const directory = mkdtempSync(join(tmpdir(), "forest-release-cli-"));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const pair = keys();
  const binary = join(directory, "9r-windows-x64.exe");
  const manifest = join(directory, "release.json");
  const signature = join(directory, "release.json.sig");
  const bytes = Buffer.from("local CLI release fixture");
  writeFileSync(binary, bytes);
  const args = [new URL("../scripts/create-release-manifest.mjs", import.meta.url).pathname, binary, manifest, signature];
  const env = { PATH: process.env.PATH ?? "", RELEASE_ED25519_PRIVATE_KEY: pair.privateKey };
  const result = spawnSync(process.execPath, args, { encoding: "utf8", env });
  assert.equal(result.status, 0, result.stderr);
  const expected = createReleaseManifest(bytes, pair.privateKey);
  assert.deepEqual(readFileSync(manifest), expected.manifest);
  assert.deepEqual(readFileSync(signature), expected.signature);
  const repeated = spawnSync(process.execPath, args, { encoding: "utf8", env });
  assert.equal(repeated.status, 1);
  assert.match(repeated.stderr, /output already exists/);
  assert.deepEqual(readFileSync(manifest), expected.manifest);
  assert.deepEqual(readFileSync(signature), expected.signature);
});

test("invalid manifest lengths and detached signature lengths are rejected", () => {
  const pair = keys();
  const binary = Buffer.from("release image");
  for (const bytes of [0, 536870913, 1.5, "13"]) {
    const signed = signManifest({
      format: "forest-release-v1", filename: "9r-windows-x64.exe", sha256: "a".repeat(64), bytes,
    }, pair.privateKey);
    assert.throws(() => verifyReleaseManifest({
      ...signed, publicKeyPem: pair.publicKey, binary,
    }), /Invalid signed release manifest/);
  }
  const valid = createReleaseManifest(binary, pair.privateKey);
  assert.throws(() => verifyReleaseManifest({
    manifest: valid.manifest, signature: valid.signature.subarray(1), publicKeyPem: pair.publicKey, binary,
  }), /exactly 64 bytes/);
  assert.throws(() => createReleaseManifest(Buffer.alloc(0), pair.privateKey), /between 1 and 536870912 bytes/);
});

test("missing release signer exits before emitting installable release metadata", (t) => {
  const directory = mkdtempSync(join(tmpdir(), "forest-release-no-signer-"));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const binary = join(directory, "9r-windows-x64.exe");
  const manifest = join(directory, "release.json");
  const signature = join(directory, "release.json.sig");
  writeFileSync(binary, "local release fixture");
  const result = spawnSync(process.execPath, [
    new URL("../scripts/create-release-manifest.mjs", import.meta.url).pathname,
    binary, manifest, signature,
  ], { encoding: "utf8", env: { PATH: process.env.PATH ?? "" } });
  assert.equal(result.status, 1);
  assert.match(result.stderr, /RELEASE_ED25519_PRIVATE_KEY is required/);
  assert.throws(() => readFileSync(manifest));
  assert.throws(() => readFileSync(signature));
});
