# Download and sync stored models

Use **Cluster → Models → Store and sync model files** to download a model repository without starting an inference engine. The master creates a signed operation. The selected worker downloads and verifies the files.

## Configure worker storage

Add approved storage aliases to `config/worker.json` on each worker. An absolute path can point to another drive. Relative roots are resolved under the worker root.

```json
{
  "lifecycle": {
    "repository_bases": ["https://huggingface.co/"],
    "max_bytes_per_second": 33554432,
    "max_storage_bytes": 1099511627776,
    "storage_roots": {
      "models": "models",
      "library": "D:\\ForestModels"
    }
  }
}
```

Merge these fields into the existing configuration. Preserve the worker identity, control URL, runtime profiles, and command profiles. Create the storage folder with access for the account that runs the worker, then restart the worker.

Storage roots must not overlap each other or worker control directories. Symlinks and Windows reparse points are rejected. A dashboard request selects a locally approved alias and a relative destination directory; it cannot grant access to an arbitrary drive or control file.

## Download a repository

1. In **Security**, set up your authenticator and verify a code.
2. In **Models**, choose **Hugging Face repository**.
3. Enter an owner/repository identifier, such as `ibm-granite/granite-docling-v2-500m`.
4. Set a branch, tag, or commit. A blank revision resolves `main` to an immutable commit.
5. Select **Prepare verified recipe**.
6. Select the destination workers.
7. Enter a storage alias and relative directory, such as `library` and `documents/granite-source`.
8. Select **Download through master**.
9. Open the deployment link to inspect each worker's progress and result.

A successful result shows the resolved path, verified file count, transferred bytes, and verification time. A saved recipe appears after the deployment is created. **Load saved recipe** restores it for another operation. **Repeat download** uses that exact recipe with the currently selected workers and destination.

An existing directory is reused only after its recipe, file lengths, and SHA-256 values match. Different contents at that path are rejected. Choose another directory to store a different version.

The Hugging Face importer excludes documentation and images. It accepts up to 128 artifact files. Large files require publisher SHA-256 metadata. Small files without that metadata are fetched within bounded hashing limits. Gated repositories and interactive Hugging Face login are not supported by this importer.

## Download custom HTTPS files

1. Approve the repository prefix with `MODEL_REPO_BASE_URL` on the master.
2. Add the same prefix to `lifecycle.repository_bases` on each target worker.
3. Restart the affected processes.
4. In **Models**, choose **Custom HTTPS files**.
5. Enter the package name, immutable version, relative file names, HTTPS URLs, exact byte lengths, and publisher SHA-256 values.
6. Prepare the recipe, choose the destination, and download it.

Custom URLs must remain within approved repository prefixes through redirects. Hugging Face redirects use a restricted HTTPS host list. Plain HTTP, credentials in URLs, unapproved destinations, traversal paths, and unsupported file types are rejected.

## Enable direct LAN transfer

Add `lan_sync` to each worker's existing configuration. Use that worker's own private address.

```json
{
  "lan_sync": {
    "bind_addr": "192.168.1.20:20130",
    "advertised_addr": "192.168.1.20:20130",
    "certificate_path": "config/lan-sync.der",
    "private_key_path": "config/lan-sync-key.der"
  }
}
```

Restart the worker. The worker creates and retains its local TLS identity. Allow TCP port 20130 only from the trusted private subnet in the host firewall. Use a DHCP reservation or update the configured addresses when the LAN address changes.

1. Load a saved recipe in **Models**.
2. Under **Direct LAN sync of this package**, select a verified source location.
3. Select a different destination worker.
4. Set the destination storage alias and relative directory above the sync controls.
5. Select **Sync verified bytes over LAN**.
6. Open the deployment result and check its source worker and resolved destination.

The destination connects directly to the source using the certificate pinned in the signed operation. The source verifies the signature, expiry, package, source path, and destination private IP. The destination verifies every file length and hash. Model bytes do not pass through the master's WebSocket connection.

Both workers need routed private connectivity. The same Wi-Fi network works when client isolation and host firewalls permit the connection. Workers on separate networks need a private VPN or overlay network, or a repeat provider download. Outbound WSS control works behind CGNAT, but does not create a private data route between unrelated networks.

A LAN grant remains valid for its authorized files until it expires. It is not consumed by the first HTTP request. The source limits accepted connections to eight; a separate LAN bandwidth setting is not implemented. Configure supported RFC1918 IPv4 or IPv6 unique-local addresses. CGNAT `100.64.0.0/10`, loopback, public, and link-local addresses are not accepted. A routed VPN must preserve the signed destination IP observed by the source.

The master supplies peer addresses/certificates from authenticated registration and verified source-location receipts. There is no UDP broadcast, mDNS, subnet scan, automatic peer selection, WAN relay, or silent provider fallback. Select one source and destination for each copy. A cross-site VPN still carries bytes over its underlying ISP links. See the [current model guide](../docs/models.md#sync-verified-files-over-lan) for expiry and timeout limits and [dated Windows storage acceptance](stored-models-acceptance-2026-12-08.md) for its exact evidence scope.

## Inspect the saved path

Each successful copy records its recipe and location in four places:

- `forest.package.json` inside the stored directory contains the immutable recipe.
- `state/model-locations.json` under the worker root contains the resolved absolute path and transfer provenance.
- `state/operations.sqlite` contains the worker's durable location receipt and operation journal.
- PostgreSQL `model_packages` and `model_locations` contain the master's recipe and verified location receipts.

The dashboard's **Verified stored locations** and deployment results expose these paths. A stored package does not automatically become a runnable model. Select an engine and register an inference integration separately. Granite Docling uses safetensors; downloading it does not make it a llama.cpp GGUF model.

## Run worker commands

In **Deployments**, select **Run approved command**, choose workers, and choose their shared locally approved profile. The **Command input** editor is always visible. It becomes editable for a profile that accepts remote arguments or a shell command. Fixed profiles accept no remote input.

Verify MFA, review the exact operation, select the confirmation checkbox, and run it. Results show each worker's exit code, output, errors, duration, and truncation status. Commands run as the worker account. A SYSTEM worker therefore executes its approved commands as SYSTEM.

Command profiles are configured locally in `config/worker.json`; the dashboard cannot turn an unapproved executable into an approved profile. See [worker command profiles](worker-commands.md) for the available fields.

## Recover an unavailable authenticator

If no authenticator is enrolled, use **Security → Create authenticator enrollment**. Add the generated secret to a TOTP authenticator, then verify its first code. Replacement and disable require a fresh code from the currently enrolled authenticator.

If that authenticator is unavailable, use the local recovery command on the master host with its existing PostgreSQL environment loaded:

```sh
9r admin recover-mfa --user-id ACCOUNT_ID --confirm ACCOUNT_ID
```

Replace both occurrences with the exact administrator account ID shown in Security. The command requires local database authority. It clears the authenticator, revokes all account sessions, removes outstanding Telegram confirmation nonces, and writes `mfa.local_recovery` to the audit log. Sign in again and enroll your own authenticator. Do not expose the PostgreSQL URL or MFA encryption key in a support message.
