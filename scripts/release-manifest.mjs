import { createHash, createPrivateKey, createPublicKey, sign, verify } from "node:crypto";

export const MAX_RELEASE_BYTES = 536870912;
export const WINDOWS_RELEASE_FILENAME = "9r-windows-x64.exe";

function asBytes(value, name) {
  if (Buffer.isBuffer(value)) return value;
  if (value instanceof Uint8Array) return Buffer.from(value);
  throw new TypeError(`${name} must be a byte buffer`);
}

function requireEd25519Key(key, createKey, name) {
  let parsed;
  try {
    parsed = createKey(key);
  } catch {
    throw new Error(`${name} is not a valid Ed25519 key`);
  }
  if (parsed.asymmetricKeyType !== "ed25519") {
    throw new Error(`${name} must be an Ed25519 key`);
  }
  return parsed;
}

export function createReleaseManifest(binary, privateKeyPem) {
  const bytes = asBytes(binary, "binary");
  if (bytes.length === 0 || bytes.length > MAX_RELEASE_BYTES) {
    throw new Error(`Windows release binary length must be between 1 and ${MAX_RELEASE_BYTES} bytes`);
  }
  const privateKey = requireEd25519Key(privateKeyPem, createPrivateKey, "RELEASE_ED25519_PRIVATE_KEY");
  const value = {
    format: "forest-release-v1",
    filename: WINDOWS_RELEASE_FILENAME,
    sha256: createHash("sha256").update(bytes).digest("hex"),
    bytes: bytes.length,
  };
  const manifest = Buffer.from(JSON.stringify(value), "utf8");
  return { manifest, signature: sign(null, manifest, privateKey) };
}

export function verifyReleaseManifest({ manifest, signature, publicKeyPem, binary }) {
  const rawManifest = asBytes(manifest, "manifest");
  const rawSignature = asBytes(signature, "signature");
  const releaseBinary = asBytes(binary, "binary");
  if (rawSignature.length !== 64) throw new Error("Release signature must be exactly 64 bytes");
  const publicKey = requireEd25519Key(publicKeyPem, createPublicKey, "publicKeyPem");
  if (!verify(null, rawManifest, publicKey, rawSignature)) {
    throw new Error("Ed25519 release signature verification failed");
  }

  let value;
  try {
    value = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(rawManifest));
  } catch {
    throw new Error("Signed release manifest is not valid UTF-8 JSON");
  }
  if (!value || typeof value !== "object" || Array.isArray(value) ||
      Object.keys(value).sort().join(",") !== "bytes,filename,format,sha256" ||
      value.format !== "forest-release-v1" || value.filename !== WINDOWS_RELEASE_FILENAME ||
      !Number.isSafeInteger(value.bytes) || value.bytes < 1 || value.bytes > MAX_RELEASE_BYTES ||
      typeof value.sha256 !== "string" || !/^[a-f0-9]{64}$/.test(value.sha256)) {
    throw new Error("Invalid signed release manifest fields or byte length");
  }
  if (value.bytes !== releaseBinary.length || createHash("sha256").update(releaseBinary).digest("hex") !== value.sha256) {
    throw new Error("Release binary length or SHA-256 does not match the signed manifest");
  }
  return value;
}
