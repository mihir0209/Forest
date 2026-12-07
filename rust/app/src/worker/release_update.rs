use super::{config::WorkerConfig, lifecycle_fs};
use crate::cluster::signing::{self, Action, SignedOperation};
#[cfg(windows)]
use crate::worker::operations::public_key;
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::path::PathBuf;
#[cfg(windows)]
use std::{io::Write, path::Path, time::Duration};

#[cfg(windows)]
const MANIFEST_MAX: u64 = 65_536;
#[cfg(windows)]
const SIGNATURE_BYTES: u64 = 64;
#[cfg(windows)]
const BINARY_MAX: u64 = 536_870_912;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingUpdate {
    pub operation_id: String,
    pub sha256: String,
    pub previous_sha256: String,
    pub executable: PathBuf,
    pub staged: PathBuf,
    pub backup: PathBuf,
    pub task_name: String,
    pub state: String,
}

fn intent_path(config: &WorkerConfig, id: &str) -> PathBuf {
    config
        .root
        .join("state")
        .join(format!("worker-update-{id}.json"))
}

#[cfg(windows)]
fn release_source<'a>(signed: &'a SignedOperation, key: &str) -> Result<&'a str> {
    signed
        .operation
        .sources
        .get(key)
        .map(|grant| grant.url.as_str())
        .with_context(|| format!("Missing signed release source {key}"))
}

pub async fn prepare(
    _config: &WorkerConfig,
    signed: &SignedOperation,
) -> Result<serde_json::Value> {
    ensure!(
        signed.operation.action == Action::UpdateAgent,
        "Not a worker update operation"
    );
    #[cfg(not(windows))]
    anyhow::bail!("Signed worker binary updates are supported only on Windows");
    #[cfg(windows)]
    {
        let config = _config;
        validate_managed_launcher(
            config,
            std::env::var("FOREST_WORKER_LAUNCHER_PROTOCOL")
                .ok()
                .as_deref(),
        )?;
        use crate::cluster::signing::{
            WINDOWS_RELEASE_BINARY, WINDOWS_RELEASE_MANIFEST, WINDOWS_RELEASE_SIGNATURE,
        };
        let id = &signed.operation.operation_id;
        let staging = config
            .root
            .join("staging")
            .join(format!("worker-update-{id}"));
        super::config::reject_links(&staging)?;
        std::fs::create_dir_all(&staging)?;
        let manifest_path = staging.join("release.json");
        let signature_path = staging.join("release.json.sig");
        let binary_path = staging.join("9r-windows-x64.exe");
        download_bounded(
            release_source(signed, WINDOWS_RELEASE_MANIFEST)?,
            &manifest_path,
            MANIFEST_MAX,
            None,
        )
        .await?;
        download_bounded(
            release_source(signed, WINDOWS_RELEASE_SIGNATURE)?,
            &signature_path,
            SIGNATURE_BYTES,
            Some(SIGNATURE_BYTES),
        )
        .await?;
        let release = read_release(&public_key(config)?, &manifest_path, &signature_path)?;
        downloads::storage_check(config, release.bytes)?;
        download_bounded(
            release_source(signed, WINDOWS_RELEASE_BINARY)?,
            &binary_path,
            release.bytes,
            Some(release.bytes),
        )
        .await?;
        ensure!(
            downloads::file_hash(&binary_path)? == release.sha256,
            "Release binary SHA256 mismatch"
        );

        let executable = config.root.join("bin/9r.exe");
        super::config::reject_links(&executable)?;
        ensure!(
            std::env::current_exe()?.canonicalize()? == executable.canonicalize()?,
            "Worker executable is not the managed bin/9r.exe"
        );
        let parent = executable
            .parent()
            .context("Worker executable has no parent")?;
        let staged = parent.join(format!("9r.exe.update-{id}.new"));
        let backup = parent.join(format!("9r.exe.previous-{id}"));
        super::config::reject_links(&staged)?;
        super::config::reject_links(&backup)?;
        ensure!(
            !staged.exists() && !backup.exists(),
            "Update staging or backup path already exists"
        );
        std::fs::copy(&binary_path, &staged)?;
        std::fs::OpenOptions::new()
            .write(true)
            .open(&staged)?
            .sync_all()?;
        ensure!(
            std::fs::metadata(&staged)?.len() == release.bytes
                && downloads::file_hash(&staged)? == release.sha256,
            "Staged worker failed length or digest verification"
        );
        let intent = PendingUpdate {
            operation_id: id.clone(),
            sha256: release.sha256,
            previous_sha256: downloads::file_hash(&executable)?,
            executable,
            staged,
            backup,
            task_name: format!("AI-Cluster-{}", config.worker_id),
            state: "staged".into(),
        };
        lifecycle_fs::atomic(&intent_path(config, id), &serde_json::to_vec(&intent)?)?;
        Ok(
            json!({"restart_agent":true,"restart_mode":"windows_binary_update","sha256":intent.sha256,"previous_executable":intent.backup.file_name().map(|name|name.to_string_lossy().into_owned())}),
        )
    }
}

use super::downloads;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg(windows)]
struct ReleaseManifest {
    format: String,
    filename: String,
    bytes: u64,
    sha256: String,
}

#[cfg(windows)]
struct VerifiedRelease {
    bytes: u64,
    sha256: String,
}

#[cfg(windows)]
fn read_release(public: &[u8], manifest: &Path, signature: &Path) -> Result<VerifiedRelease> {
    use base64::Engine;
    let bytes = lifecycle_fs::read(manifest, MANIFEST_MAX)?;
    let signature = lifecycle_fs::read(signature, SIGNATURE_BYTES)?;
    ensure!(
        signature.len() as u64 == SIGNATURE_BYTES,
        "Release signature must be exactly 64 bytes"
    );
    signing::verify(
        public,
        &bytes,
        &base64::engine::general_purpose::STANDARD.encode(signature),
    )?;
    let release: ReleaseManifest = serde_json::from_slice(&bytes)?;
    ensure!(
        release.format == "forest-release-v1"
            && release.filename == "9r-windows-x64.exe"
            && (1..=BINARY_MAX).contains(&release.bytes),
        "Invalid signed release manifest"
    );
    let sha256 = release.sha256.to_ascii_lowercase();
    super::config::validate_digest(&sha256)?;
    Ok(VerifiedRelease {
        bytes: release.bytes,
        sha256,
    })
}

#[cfg(windows)]
async fn download_bounded(
    url_text: &str,
    destination: &Path,
    limit: u64,
    exact: Option<u64>,
) -> Result<()> {
    let url = signing::https_url(url_text)?;
    ensure!(
        url.query().is_none(),
        "Release source cannot contain a query"
    );
    super::config::reject_links(destination)?;
    if destination.exists() {
        let mut permissions = std::fs::metadata(destination)?.permissions();
        ensure!(
            std::fs::metadata(destination)?.is_file(),
            "Release staging destination is not a file"
        );
        permissions.set_readonly(false);
        std::fs::set_permissions(destination, permissions)?;
        std::fs::remove_file(destination)?;
    }
    let result = async {
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .read_timeout(Duration::from_secs(20))
            .build()?;
        let response = client
            .get(url)
            .send()
            .await
            .map_err(|_| anyhow::anyhow!("Release request failed"))?;
        ensure!(
            response.status() == reqwest::StatusCode::OK,
            "Release redirect or status rejected"
        );
        ensure!(
            response
                .content_length()
                .is_none_or(|length| length <= limit),
            "Release response exceeds size limit"
        );
        if let Some(expected) = exact {
            ensure!(
                response
                    .content_length()
                    .is_none_or(|length| length == expected),
                "Release response length mismatch"
            );
        }
        let parent = destination
            .parent()
            .context("Missing release staging directory")?;
        super::config::reject_links(parent)?;
        let mut output = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(destination)?;
        let mut stream = response.bytes_stream();
        let mut received = 0u64;
        use futures_util::StreamExt;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| anyhow::anyhow!("Release download interrupted"))?;
            received = received
                .checked_add(chunk.len() as u64)
                .context("Release size overflow")?;
            ensure!(
                received <= limit && exact.is_none_or(|expected| received <= expected),
                "Release response exceeds authenticated size"
            );
            output.write_all(&chunk)?;
        }
        ensure!(
            exact.is_none_or(|expected| received == expected),
            "Release response length mismatch"
        );
        output.sync_all()?;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    if result.is_err() && destination.exists() {
        let _ = std::fs::remove_file(destination);
    }
    result
}

pub fn load_intent(config: &WorkerConfig, id: &str) -> Result<PendingUpdate> {
    signing::identity(id)?;
    let intent: PendingUpdate =
        serde_json::from_slice(&lifecycle_fs::read(&intent_path(config, id), 16_384)?)?;
    ensure!(
        intent.operation_id == id && intent.task_name == format!("AI-Cluster-{}", config.worker_id),
        "Worker update intent identity mismatch"
    );
    let parent = intent
        .executable
        .parent()
        .context("Invalid worker executable path")?;
    ensure!(
        parent == config.root.join("bin"),
        "Update executable must be inside the managed worker bin directory"
    );
    ensure!(
        intent.staged.parent() == Some(parent) && intent.backup.parent() == Some(parent),
        "Update files must be staged beside the worker executable"
    );
    ensure!(
        intent
            .executable
            .file_name()
            .is_some_and(|name| name.to_string_lossy().eq_ignore_ascii_case("9r.exe")),
        "Invalid managed executable path"
    );
    ensure!(
        intent
            .staged
            .file_name()
            .is_some_and(|name| name.to_string_lossy() == format!("9r.exe.update-{id}.new"))
            && intent
                .backup
                .file_name()
                .is_some_and(|name| name.to_string_lossy() == format!("9r.exe.previous-{id}")),
        "Invalid update stage or backup name"
    );
    super::config::validate_digest(&intent.sha256)?;
    super::config::validate_digest(&intent.previous_sha256)?;
    ensure!(
        matches!(
            intent.state.as_str(),
            "staged" | "handoff_started" | "complete" | "failed"
        ),
        "Invalid worker update state"
    );
    Ok(intent)
}

pub fn result_for_replacement(config: &WorkerConfig, id: &str) -> Result<serde_json::Value> {
    let mut intent = load_intent(config, id)?;
    let executable = std::env::current_exe()?;
    let updated = executable.canonicalize()? == intent.executable.canonicalize()?
        && downloads::file_hash(&executable)? == intent.sha256;
    intent.state = if updated { "complete" } else { "failed" }.into();
    lifecycle_fs::atomic(&intent_path(config, id), &serde_json::to_vec(&intent)?)?;
    if updated {
        Ok(
            json!({"stage":"complete","success":true,"result":{"updated":true,"sha256":intent.sha256,"backup":intent.backup.file_name().map(|name|name.to_string_lossy().into_owned()),"runtime_health_checked":false}}),
        )
    } else {
        Ok(
            json!({"stage":"failed","success":false,"error_code":"worker_update_replacement_failed","result":{"updated":false,"previous_executable_preserved":intent.backup.exists(),"runtime_health_checked":false}}),
        )
    }
}

#[cfg(test)]
mod handoff_tests {
    use super::*;

    fn fixture() -> (WorkerConfig, String) {
        let config = WorkerConfig::new(
            "PC01",
            "wss://master.test/ws/v1/workers",
            std::env::temp_dir().join(format!(
                "forest-handoff-{}",
                crate::cluster::protocol::identifier()
            )),
        )
        .unwrap();
        config.create_layout().unwrap();
        std::fs::write(
            config.root.join("start-worker.ps1"),
            config.startup_logging_script().unwrap(),
        )
        .unwrap();
        let id = "update.release-001".to_owned();
        let intent = PendingUpdate {
            operation_id: id.clone(),
            sha256: signing::sha256(b"replacement"),
            previous_sha256: signing::sha256(b"old"),
            executable: config.root.join("bin/9r.exe"),
            staged: config.root.join(format!("bin/9r.exe.update-{id}.new")),
            backup: config.root.join(format!("bin/9r.exe.previous-{id}")),
            task_name: "AI-Cluster-PC01".into(),
            state: "staged".into(),
        };
        std::fs::write(&intent.executable, b"old").unwrap();
        std::fs::write(&intent.staged, b"replacement").unwrap();
        lifecycle_fs::atomic(
            &intent_path(&config, &id),
            &serde_json::to_vec(&intent).unwrap(),
        )
        .unwrap();
        (config, id)
    }

    #[test]
    fn worker_update_handoff_publishes_protected_request_without_touching_running_binary() {
        let (config, id) = fixture();
        validate_managed_launcher(&config, Some("forest-update-v1")).unwrap();
        stage_handoff(&config, &id).unwrap();
        let request =
            lifecycle_fs::read(&config.root.join("state/worker-update-handoff.json"), 4096)
                .unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&request).unwrap(),
            json!({"operation_id":id})
        );
        let intent = load_intent(&config, &id).unwrap();
        assert_eq!(intent.state, "handoff_started");
        assert_eq!(std::fs::read(&intent.executable).unwrap(), b"old");
        assert_eq!(std::fs::read(&intent.staged).unwrap(), b"replacement");
        assert!(!intent.backup.exists());
        assert!(stage_handoff(&config, &id).is_err());
        std::fs::remove_dir_all(config.root).unwrap();
    }

    #[test]
    fn worker_update_handoff_rejects_old_or_changed_launcher_and_outside_executable() {
        let (config, id) = fixture();
        assert!(validate_managed_launcher(&config, None).is_err());
        assert!(validate_managed_launcher(&config, Some("older-version")).is_err());
        std::fs::write(
            config.root.join("start-worker.ps1"),
            "while ($true) { start-worker }",
        )
        .unwrap();
        assert!(validate_managed_launcher(&config, Some("forest-update-v1")).is_err());
        let mut intent = load_intent(&config, &id).unwrap();
        intent.executable = config.root.join("9r.exe");
        intent.staged = config.root.join(format!("9r.exe.update-{id}.new"));
        intent.backup = config.root.join(format!("9r.exe.previous-{id}"));
        lifecycle_fs::atomic(
            &intent_path(&config, &id),
            &serde_json::to_vec(&intent).unwrap(),
        )
        .unwrap();
        assert!(stage_handoff(&config, &id).is_err());
        assert!(
            !config
                .root
                .join("state/worker-update-handoff.json")
                .exists()
        );
        std::fs::remove_dir_all(config.root).unwrap();
    }

    #[test]
    fn worker_update_handoff_does_not_overwrite_another_pending_request() {
        let (config, id) = fixture();
        let request = config.root.join("state/worker-update-handoff.json");
        std::fs::write(&request, b"existing request").unwrap();
        assert!(stage_handoff(&config, &id).is_err());
        assert_eq!(std::fs::read(&request).unwrap(), b"existing request");
        assert_eq!(load_intent(&config, &id).unwrap().state, "staged");
        std::fs::remove_dir_all(config.root).unwrap();
    }

    #[test]
    fn generated_handoff_runs_after_launcher_child_exit_without_task_restart_or_wait() {
        let (config, id) = fixture();
        let intent = load_intent(&config, &id).unwrap();
        let script = handoff_script(&intent);
        assert!(script.contains("Remove-Item -LiteralPath $handoff"));
        assert!(script.contains("[System.IO.File]::Replace($stage, $exe, $backup)"));
        assert!(script.contains("Test-Digest $backup $previous"));
        assert!(!script.contains("Get-ScheduledTask"));
        assert!(!script.contains("Start-ScheduledTask"));
        assert!(!script.contains("Get-Process -Id"));
        let launcher = config.startup_logging_script().unwrap();
        assert!(launcher.contains("worker-update-handoff.json"));
        assert!(launcher.contains("worker-update-' + $handoff.operation_id + '.ps1"));
        assert!(launcher.contains("ExecutionPolicy Bypass -File $helperPath"));
        std::fs::remove_dir_all(config.root).unwrap();
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HandoffFailureReceipt {
    format: String,
    operation_id: String,
    compensation_complete: bool,
    rollback_succeeded: bool,
    scheduled_task_restart_succeeded: bool,
}

fn handoff_result_path(config: &WorkerConfig, id: &str) -> PathBuf {
    config
        .root
        .join("state")
        .join(format!("worker-update-{id}.result.json"))
}

/// Imports the sidecar written by PowerShell when a handoff cannot complete.
/// The receipt is consumed only after its failure event is committed to SQLite.
pub fn import_handoff_result(
    config: &WorkerConfig,
    journal: &mut super::journal::Journal,
) -> Result<()> {
    let Some(id) = journal.pending_restart()? else {
        return Ok(());
    };
    let path = handoff_result_path(config, &id);
    if !path.exists() {
        return Ok(());
    }
    super::config::reject_links(&path)?;
    let intent = load_intent(config, &id)?;
    ensure!(
        intent.state == "handoff_started",
        "Worker update failure receipt has no active handoff"
    );
    let receipt: HandoffFailureReceipt = serde_json::from_slice(&lifecycle_fs::read(&path, 4096)?)?;
    ensure!(
        receipt.format == "forest-worker-update-result-v1" && receipt.operation_id == id,
        "Worker update failure receipt identity mismatch"
    );

    let record = journal
        .get(&id)?
        .context("Worker update failure receipt has no operation journal record")?;
    match record.state {
        super::journal::OperationState::Running | super::journal::OperationState::Interrupted => {
            journal.operation_event(
                &id,
                "OP_RESULT",
                json!({
                    "stage":"failed",
                    "success":false,
                    "error_code":"worker_update_handoff_failed",
                    "result":{
                        "updated":false,
                        "compensation_complete":receipt.compensation_complete,
                        "rollback_succeeded":receipt.rollback_succeeded,
                        "scheduled_task_restart_succeeded":receipt.scheduled_task_restart_succeeded,
                        "runtime_health_checked":false
                    }
                }),
                Some(super::journal::OperationState::Failed),
            )?;
        }
        super::journal::OperationState::Failed | super::journal::OperationState::Succeeded => {}
        super::journal::OperationState::Received => {
            anyhow::bail!("Worker update failure receipt arrived before operation execution")
        }
    }
    std::fs::remove_file(path)?;
    Ok(())
}

#[cfg(any(windows, test))]
fn validate_managed_launcher(config: &WorkerConfig, protocol: Option<&str>) -> Result<()> {
    ensure!(
        protocol == Some("forest-update-v1"),
        "Worker update requires the current managed launcher; reinstall the launcher and restart its scheduled task"
    );
    let script = config.root.join("start-worker.ps1");
    let expected = config.startup_logging_script()?;
    ensure!(
        lifecycle_fs::read(&script, 32768)? == expected.as_bytes(),
        "Worker launcher differs from the managed update protocol; reinstall the launcher and restart its scheduled task"
    );
    Ok(())
}

#[cfg(windows)]
pub fn launch_handoff(config: &WorkerConfig, id: &str) -> Result<()> {
    validate_managed_launcher(
        config,
        std::env::var("FOREST_WORKER_LAUNCHER_PROTOCOL")
            .ok()
            .as_deref(),
    )?;
    stage_handoff(config, id)
}

#[cfg(any(windows, test))]
fn stage_handoff(config: &WorkerConfig, id: &str) -> Result<()> {
    let mut intent = load_intent(config, id)?;
    ensure!(
        intent.state == "staged",
        "Worker update handoff is not staged"
    );
    let script_path = config
        .root
        .join("state")
        .join(format!("worker-update-{id}.ps1"));
    let receipt_path = handoff_result_path(config, id);
    let handoff_path = config.root.join("state/worker-update-handoff.json");
    super::config::reject_links(&script_path)?;
    super::config::reject_links(&receipt_path)?;
    super::config::reject_links(&handoff_path)?;
    ensure!(
        !handoff_path.exists(),
        "Another worker update handoff is pending"
    );
    let script = handoff_script(&intent);
    lifecycle_fs::atomic(&script_path, script.as_bytes())?;
    intent.state = "handoff_started".into();
    lifecycle_fs::atomic(&intent_path(config, id), &serde_json::to_vec(&intent)?)?;
    lifecycle_fs::atomic(
        &handoff_path,
        &serde_json::to_vec(&json!({"operation_id":id}))?,
    )?;
    Ok(())
}

#[cfg(not(windows))]
pub fn launch_handoff(_config: &WorkerConfig, _id: &str) -> Result<()> {
    anyhow::bail!("Worker executable handoff requires Windows")
}

#[cfg(any(windows, test))]
fn handoff_script(intent: &PendingUpdate) -> String {
    format!(
        r#"$ErrorActionPreference = 'Stop'
$bin = Join-Path (Split-Path -Parent $PSScriptRoot) 'bin'
$exe = Join-Path $bin '9r.exe'
$stage = Join-Path $bin '9r.exe.update-{operation_id}.new'
$backup = Join-Path $bin '9r.exe.previous-{operation_id}'
$expected = '{sha}'
$previous = '{previous_sha}'
$receipt = Join-Path $PSScriptRoot 'worker-update-{operation_id}.result.json'
$handoff = Join-Path $PSScriptRoot 'worker-update-handoff.json'
$safePaths = $false
$rollbackSucceeded = $true
$taskRestartSucceeded = $false
function Assert-RegularFileIfPresent([string]$path) {{
    $item = Get-Item -LiteralPath $path -Force -ErrorAction SilentlyContinue
    if ($item -and ($item.PSIsContainer -or ($item.Attributes -band [System.IO.FileAttributes]::ReparsePoint))) {{
        throw 'Unsafe worker update file'
    }}
}}
function Test-Digest([string]$path, [string]$hash) {{
    return (Test-Path -LiteralPath $path -PathType Leaf) -and ((Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash.ToLowerInvariant() -eq $hash)
}}
function Write-FailureReceipt([bool]$compensationComplete, [bool]$rollback, [bool]$taskRestart) {{
    $payload = [ordered]@{{
        format = 'forest-worker-update-result-v1'
        operation_id = '{operation_id}'
        compensation_complete = $compensationComplete
        rollback_succeeded = $rollback
        scheduled_task_restart_succeeded = $taskRestart
    }} | ConvertTo-Json -Compress
    $temporary = "$receipt.tmp"
    Assert-RegularFileIfPresent $temporary
    [System.IO.File]::WriteAllText($temporary, $payload, [System.Text.UTF8Encoding]::new($false))
    $stream = [System.IO.File]::Open($temporary, [System.IO.FileMode]::Open, [System.IO.FileAccess]::ReadWrite, [System.IO.FileShare]::None)
    try {{ $stream.Flush($true) }} finally {{ $stream.Dispose() }}
    if ([System.IO.File]::Exists($receipt)) {{
        [System.IO.File]::Replace($temporary, $receipt, [NullString]::Value)
    }} else {{
        [System.IO.File]::Move($temporary, $receipt)
    }}
}}
function Restore-Previous {{
    if (Test-Digest $exe $previous) {{ return }}
    if (-not (Test-Digest $backup $previous)) {{ throw 'Previous worker executable is unavailable or changed' }}
    if (Test-Path -LiteralPath $exe) {{
        [System.IO.File]::Replace($backup, $exe, [NullString]::Value)
    }} else {{
        [System.IO.File]::Move($backup, $exe)
    }}
    if (-not (Test-Digest $exe $previous)) {{ throw 'Restored worker digest mismatch' }}
}}
$failure = $false
try {{
    # The managed launcher calls this helper after its native child has exited.
    foreach ($path in @($exe, $stage, $backup, $receipt, $handoff)) {{
        Assert-RegularFileIfPresent $path
    }}
    $safePaths = $true
    $hasExe = Test-Path -LiteralPath $exe
    $hasBackup = Test-Path -LiteralPath $backup
    if (Test-Path -LiteralPath $receipt) {{
        # Finish prior compensation before removing the marker. Never retry a
        # candidate whose failure receipt is already waiting for the worker.
        throw 'Worker update already failed'
    }}
    if (-not (Test-Digest $exe $expected)) {{
        if ($hasExe -and $hasBackup) {{ throw 'Worker backup already exists' }}
        if (-not (Test-Digest $stage $expected)) {{ throw 'Staged worker digest changed' }}
        if ($hasExe) {{
            if (-not (Test-Digest $exe $previous)) {{ throw 'Active worker digest changed' }}
            [System.IO.File]::Replace($stage, $exe, $backup)
        }} elseif (Test-Digest $backup $previous) {{
            [System.IO.File]::Move($stage, $exe)
        }} else {{
            throw 'Previous worker executable is unavailable'
        }}
        if (-not (Test-Digest $exe $expected)) {{ throw 'Installed worker digest mismatch' }}
    }}
    Remove-Item -LiteralPath $handoff -Force -ErrorAction Stop
}} catch {{
    $failure = $true
    if ($safePaths) {{
        # Persist the operation outcome before compensation can itself fail.
        try {{ Write-FailureReceipt $false $false $false }} catch {{ }}
        try {{ Restore-Previous }} catch {{ $rollbackSucceeded = $false }}
        try {{
            Write-FailureReceipt $true $rollbackSucceeded $taskRestartSucceeded
            # The original launcher resumes the protected worker config after return.
            if ($rollbackSucceeded) {{ Remove-Item -LiteralPath $handoff -Force -ErrorAction Stop }}
        }} catch {{ }}
    }}
}}
if ($failure) {{
    exit 1
}}
exit 0
"#,
        sha = intent.sha256,
        previous_sha = intent.previous_sha256,
        operation_id = intent.operation_id
    )
}
