use super::{
    config::{ApprovedModel, WorkerConfig},
    downloads::{self, Downloader},
    journal::{BeginOutcome, Journal, OperationState},
    lifecycle_fs,
    runtime::Runtime,
};
use crate::cluster::signing::{self, Action, SignedManifest, SignedOperation};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelIdentity {
    pub model_id: String,
    pub version: String,
}

#[derive(Default, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ActiveModels {
    pub initialized: bool,
    pub current: Option<ModelIdentity>,
    pub previous: Option<ModelIdentity>,
    pub drained: bool,
}

pub fn active_models(config: &WorkerConfig) -> Result<ActiveModels> {
    let path = config.root.join("state/active-models.json");
    let active: ActiveModels = if path.exists() {
        serde_json::from_slice(&lifecycle_fs::read(&path, 65536)?)?
    } else { ActiveModels::default() };
    for model in [&active.current, &active.previous].into_iter().flatten() {
        signing::identity(&model.model_id)?;
        signing::identity(&model.version)?;
    }
    Ok(active)
}

fn save_active(config: &WorkerConfig, active: &ActiveModels) -> Result<()> {
    lifecycle_fs::atomic(
        &config.root.join("state/active-models.json"),
        &serde_json::to_vec(active)?,
    )
}

pub fn is_active(config: &WorkerConfig, model: &str, version: &str) -> bool {
    active_models(config).is_ok_and(|active| {
        !active.drained
            && (active
                .current
                .as_ref()
                .is_some_and(|current| current.model_id == model && current.version == version)
                || (!active.initialized
                    && config.llama.as_ref().is_some_and(|llama| {
                        llama.models.iter().any(|configured| {
                            configured.model_id == model && configured.version == version
                        })
                    })))
            || (!active.drained
                && config
                    .openai_compatible
                    .iter()
                    .any(|profile| profile.model_id == model && profile.version == version))
    })
}

pub fn public_key(config: &WorkerConfig) -> Result<Vec<u8>> {
    let bytes = lifecycle_fs::read(&config.root.join("config/deployment-public.pem"), 8192)?;
    signing::decode_key(std::str::from_utf8(&bytes)?, false)
}

pub fn verify_operation(config: &WorkerConfig, signed: &SignedOperation) -> Result<()> {
    signed.verify(
        &public_key(config)?,
        &config.worker_id,
        chrono::Utc::now().timestamp(),
    )?;
    if signed.operation.action == Action::UpdateAgent {
        for grant in signed.operation.sources.values() {
            signing::https_url(&grant.url)?;
        }
    } else if matches!(signed.operation.action, Action::FetchPackage | Action::SyncPackage) {
        for grant in signed.operation.sources.values() {
            super::super::cluster::packages::source_allowed(&grant.url, &config.lifecycle.repository_bases)?;
        }
    } else {
        for grant in signed.operation.sources.values() {
            signing::approved_url(&grant.url, &config.lifecycle.repository_bases)?;
        }
    }
    Ok(())
}

fn package_path(config: &WorkerConfig, model: &str, version: &str) -> Result<PathBuf> {
    signing::identity(model)?;
    signing::identity(version)?;
    for (parent, name) in [
        (config.root.join("models"), model),
        (config.root.join("models").join(model), version),
    ] {
        super::config::reject_links(&parent)?;
        if parent.exists() {
            for entry in std::fs::read_dir(&parent)? {
                let name_on_disk = entry?.file_name();
                let name_on_disk = name_on_disk.to_string_lossy();
                ensure!(
                    !name_on_disk.eq_ignore_ascii_case(name) || name_on_disk == name,
                    "Case-colliding model path rejected"
                );
            }
        }
    }
    let path = config.root.join("models").join(model).join(version);
    super::config::reject_links(&path)?;
    Ok(path)
}

fn installed(config: &WorkerConfig, model: &str, version: &str) -> Result<SignedManifest> {
    let path = package_path(config, model, version)?.join("forest.manifest.json");
    let signed: SignedManifest = serde_json::from_slice(&lifecycle_fs::read(&path, 131072)?)?;
    signed.verify(&public_key(config)?)?;
    ensure!(
        signed.manifest.model_id == model && signed.manifest.version == version,
        "Installed manifest identity mismatch"
    );
    Ok(signed)
}

pub(super) fn managed(
    config: &WorkerConfig,
    verify_files: bool,
) -> Result<Vec<(SignedManifest, bool)>> {
    let root = config.root.join("models");
    super::config::reject_links(&root)?;
    let mut result = Vec::new();
    if !root.exists() {
        return Ok(result);
    }
    let mut identities = HashSet::new();
    for model in std::fs::read_dir(&root)? {
        let model = model?;
        super::config::reject_links(&model.path())?;
        if !model.file_type()?.is_dir() {
            continue;
        }
        let model_id = model
            .file_name()
            .into_string()
            .map_err(|_| anyhow::anyhow!("Invalid installed model directory"))?;
        signing::identity(&model_id)?;
        for version in std::fs::read_dir(model.path())? {
            let version = version?;
            super::config::reject_links(&version.path())?;
            if !version.file_type()?.is_dir()
                || !version.path().join("forest.manifest.json").exists()
            {
                continue;
            }
            let version_name = version
                .file_name()
                .into_string()
                .map_err(|_| anyhow::anyhow!("Invalid installed version directory"))?;
            let signed = installed(config, &model_id, &version_name)?;
            ensure!(
                identities.insert((
                    model_id.to_ascii_lowercase(),
                    version_name.to_ascii_lowercase()
                )) && result.len() < 128,
                "Duplicate or excessive installed inventory"
            );
            if verify_files {
                verify_package(config, &signed)?;
            }
            let active = is_active(config, &model_id, &version_name);
            result.push((signed, active));
        }
    }
    Ok(result)
}

pub(super) fn managed_llama(config: &WorkerConfig) -> Result<Vec<ApprovedModel>> {
    let mut models = Vec::new();
    for (signed, _) in managed(config, true)? {
        let manifest = &signed.manifest;
        if manifest.runtime != "llama.cpp"
            || config
                .llama
                .as_ref()
                .is_none_or(|llama| llama.runtime_version != manifest.runtime_version)
        {
            continue;
        }
        let file = manifest.files.first().context("Empty installed manifest")?;
        models.push(ApprovedModel {
            model_id: manifest.model_id.clone(),
            version: manifest.version.clone(),
            file: PathBuf::from("models")
                .join(&manifest.model_id)
                .join(&manifest.version)
                .join(&file.path),
            sha256: file.sha256.clone(),
            manifest_sha256: manifest.digest()?,
            workload: manifest.workload.clone(),
        });
    }
    Ok(models)
}

fn verify_package(config: &WorkerConfig, signed: &SignedManifest) -> Result<()> {
    let manifest = &signed.manifest;
    for file in &manifest.files {
        let relative = PathBuf::from("models")
            .join(&manifest.model_id)
            .join(&manifest.version)
            .join(&file.path);
        ensure!(
            std::fs::metadata(config.root.join(&relative))?.len() == file.bytes,
            "Installed artifact length mismatch"
        );
        super::runtime::verify_file(&config.root, &relative, &file.sha256, true)?;
    }
    Ok(())
}

async fn verify_package_async(config: &WorkerConfig, signed: &SignedManifest) -> Result<()> {
    let config = config.clone();
    let signed = signed.clone();
    tokio::task::spawn_blocking(move || verify_package(&config, &signed)).await?
}

pub(super) fn accept(
    config: &WorkerConfig,
    journal: &mut Journal,
    signed: &SignedOperation,
) -> Result<BeginOutcome> {
    verify_operation(config, signed)?;
    let operation = &signed.operation;
    if let Some(command) = &operation.command {
        super::command_config::CommandProfile::resolve(config, command)?;
    }
    ensure!(
        operation
            .manifest
            .as_ref()
            .is_none_or(|signed| signed.manifest.runtime != "openai-compatible"),
        "Endpoint profiles are approved locally; remote model lifecycle cannot modify them"
    );
    journal.begin(
        &operation.operation_id,
        &operation.nonce,
        &signing::sha256(&signing::canonical(operation)?),
    )
}

#[cfg(test)]
pub(super) async fn run(
    config: WorkerConfig,
    runtime: Runtime,
    signed: SignedOperation,
    cancel: CancellationToken,
    output: mpsc::Sender<Value>,
) -> (Runtime, Result<Value>) {
    run_with_redactions(config, runtime, signed, cancel, output, Vec::new()).await
}

pub(super) async fn run_with_redactions(
    config: WorkerConfig,
    mut runtime: Runtime,
    signed: SignedOperation,
    cancel: CancellationToken,
    output: mpsc::Sender<Value>,
    redactions: Vec<zeroize::Zeroizing<String>>,
) -> (Runtime, Result<Value>) {
    let result=async {
        let mut journal=Journal::open(&config.root.join("state/operations.sqlite"))?;
        let operation=&signed.operation;
        if operation.action == Action::ExecuteCommand {
            ensure!(journal.get(&operation.operation_id)?.is_some_and(|record| record.state == OperationState::Received), "Command outcome already recorded or interrupted; automatic re-execution refused");
        }
        journal.transition(&operation.operation_id,OperationState::Running,None)?;
        progress(&mut journal,&output,&operation.operation_id,"accepted",0,None).await?;
        let deadline=tokio::time::sleep(std::time::Duration::from_secs((operation.expires_at-chrono::Utc::now().timestamp()).max(0) as u64));
        let result=if let Err(error)=verify_operation(&config,&signed) {Err(error)} else {tokio::select! {biased; _=cancel.cancelled()=>Err(anyhow::anyhow!("Operation interrupted")), _=deadline=>Err(anyhow::anyhow!("Operation authorization expired")), result=async {
            if operation.action == Action::ExecuteCommand {
                super::commands::run(&config,operation.command.as_ref().context("Missing command")?,&redactions).await
            } else if operation.action == Action::SyncPackage {
                super::lan_sync::sync_from_source(&config, &signed, &output, &mut journal).await
            } else { execute(&config,&mut runtime,&signed,&mut journal,&output,None).await }
        }=>result}};
        if cancel.is_cancelled() {
            runtime.stop().await;
            if operation.action == Action::ExecuteCommand {
                let event=journal.operation_event(&operation.operation_id,"OP_RESULT",json!({"stage":"failed","success":false,"error_code":"command_interrupted_outcome_unknown","result":{"outcome":"interrupted_unknown","automatic_retry":false}}),Some(OperationState::Interrupted))?;
                let _=output.try_send(event);
            } else { journal.transition(&operation.operation_id,OperationState::Interrupted,None)?; }
            return Err(anyhow::anyhow!("Operation interrupted"));
        }
        if result.as_ref().is_ok_and(|value| value["restart_agent"] == true) {
            if operation.action == Action::UpdateAgent {
                runtime.stop().await;
            }
            journal.request_restart(&operation.operation_id)?;
            return result;
        }
        let success=result.as_ref().is_ok_and(|value|value.get("success").and_then(Value::as_bool).unwrap_or(true));
        if !success && !runtime.healthy() {runtime.stop().await;}
        let data=json!({"stage":if success {"complete"} else {"failed"},"success":success,"result":result.as_ref().ok(),"error_code":if success {None} else {Some("operation_failed")}});
        let event=journal.operation_event(&operation.operation_id,"OP_RESULT",data,Some(if success {OperationState::Succeeded} else {OperationState::Failed}))?;
        output.send(event).await.context("Operation output closed")?;
        result
    }.await;
    (runtime, result)
}

async fn progress(
    journal: &mut Journal,
    output: &mpsc::Sender<Value>,
    operation: &str,
    stage: &str,
    bytes: u64,
    total: Option<u64>,
) -> Result<()> {
    let mut payload = json!({"stage":stage,"bytes_downloaded":bytes});
    if let Some(total) = total {
        payload["total_bytes"] = json!(total);
    }
    let event = journal.operation_event(operation, "OP_PROGRESS", payload, None)?;
    output.send(event).await.context("Operation output closed")
}

pub(super) async fn execute(
    config: &WorkerConfig,
    runtime: &mut Runtime,
    signed: &SignedOperation,
    journal: &mut Journal,
    output: &mpsc::Sender<Value>,
    downloader: Option<&Downloader>,
) -> Result<Value> {
    let operation = &signed.operation;
    let mut active = active_models(config)?;
    match operation.action {
        Action::ExecuteCommand => {
            anyhow::bail!("Commands require the durable single-operation runner")
        }
        Action::GetStatus => Ok(
            json!({"worker_id":config.worker_id,"runtime_context_limit":config.runtime_templates.max_context,"active":active,"inventory":runtime.inventory()}),
        ),
        Action::InstallModel => {
            let signed = operation.manifest.as_ref().context("Missing manifest")?;
            let manifest = &signed.manifest;
            let destination = package_path(config, &manifest.model_id, &manifest.version)?;
            if destination.exists() {
                ensure!(
                    installed(config, &manifest.model_id, &manifest.version)?
                        .manifest
                        .digest()?
                        == operation.manifest_sha256,
                    "Immutable model conflict"
                );
                verify_package_async(config, signed).await?;
            } else {
                let staging = config.root.join("staging").join(&operation.operation_id);
                super::config::reject_links(&staging)?;
                let existing = if staging.exists() {
                    lifecycle_fs::usage(&staging)?
                } else {
                    0
                };
                downloads::storage_check(
                    config,
                    manifest.min_disk_bytes.saturating_sub(existing)
                        + signing::canonical(signed)?.len() as u64
                        + 4096,
                )?;
                std::fs::create_dir_all(&staging)?;
                let frozen = std::fs::metadata(staging.join("forest.manifest.json"))
                    .is_ok_and(|metadata| metadata.permissions().readonly())
                    || manifest.files.iter().any(|file| {
                        std::fs::metadata(staging.join(&file.path))
                            .is_ok_and(|metadata| metadata.permissions().readonly())
                    });
                if frozen {
                    // A prior immutable pass can stop at any file. Recover only
                    // the verified commit phase; never chmod unknown/external data.
                    let staged: SignedManifest = serde_json::from_slice(&lifecycle_fs::read(
                        &staging.join("forest.manifest.json"),
                        131072,
                    )?)?;
                    staged.verify(&public_key(config)?)?;
                    ensure!(
                        staged.manifest.digest()? == operation.manifest_sha256,
                        "Frozen staging manifest mismatch"
                    );
                    validate_staging(&staging, manifest)?;
                    let root = staging.clone();
                    let files = manifest.files.clone();
                    tokio::task::spawn_blocking(move || -> Result<()> {
                        for file in files {
                            let path = root.join(file.path);
                            super::config::reject_links(&path)?;
                            ensure!(
                                std::fs::metadata(&path)?.len() == file.bytes
                                    && downloads::file_hash(&path)? == file.sha256,
                                "Frozen staging bytes failed verification"
                            );
                        }
                        Ok(())
                    })
                    .await??;
                } else {
                    let owned_downloader;
                    let downloader = match downloader {
                        Some(downloader) => downloader,
                        None => {
                            owned_downloader = Downloader::new()?;
                            &owned_downloader
                        }
                    };
                    let mut bytes = 0u64;
                    let total = manifest.files.iter().map(|file| file.bytes).sum::<u64>();
                    for file in &manifest.files {
                        let grant = operation
                            .sources
                            .get(&file.source_id)
                            .context("Missing artifact authorization")?;
                        downloader
                            .download(
                                config,
                                journal,
                                &operation.operation_id,
                                file,
                                grant,
                                &staging.join(&file.path),
                            )
                            .await?;
                        bytes += file.bytes;
                        progress(
                            journal,
                            output,
                            &operation.operation_id,
                            "downloading",
                            bytes,
                            Some(total),
                        )
                        .await?;
                    }
                    lifecycle_fs::atomic(
                        &staging.join("forest.manifest.json"),
                        &serde_json::to_vec(signed)?,
                    )?;
                    validate_staging(&staging, manifest)?;
                }
                lifecycle_fs::immutable_tree(&staging)?;
                let parent = destination.parent().context("Missing installed parent")?;
                super::config::reject_links(parent)?;
                std::fs::create_dir_all(parent)?;
                super::config::reject_links(&destination)?;
                ensure!(!destination.exists(), "Immutable model already exists");
                std::fs::rename(&staging, &destination)?;
                lifecycle_fs::sync_parent(&destination)?;
            }
            runtime.refresh_inventory().await?;
            Ok(json!({"installed":true,"manifest_sha256":operation.manifest_sha256}))
        }
        Action::SwitchModel | Action::RestartModel => {
            let model = operation.model_id.as_deref().context("Missing model")?;
            let version = operation.version.as_deref().context("Missing version")?;
            let installed = installed(config, model, version)?;
            ensure!(
                installed.manifest.digest()? == operation.manifest_sha256,
                "Installed manifest mismatch"
            );
            verify_package_async(config, &installed).await?;
            ensure!(
                runtime.supports(model, version),
                "Approved runtime unavailable for exact model"
            );
            let previous = active.clone();
            runtime.stop().await;
            if runtime.prepare(model, version).await.is_err() {
                restore_previous(runtime, &previous).await?;
                progress(
                    journal,
                    output,
                    &operation.operation_id,
                    "rolled_back",
                    0,
                    None,
                )
                .await?;
                anyhow::bail!("Model health check failed; active pointer was not changed");
            }
            active.initialized = true;
            let selected = ModelIdentity {
                model_id: model.into(),
                version: version.into(),
            };
            if active.current.as_ref() != Some(&selected) {
                active.previous = active.current.take();
            }
            active.current = Some(selected);
            if save_active(config, &active).is_err() {
                restore_previous(runtime, &previous).await?;
                save_active(config, &previous)?;
                anyhow::bail!("Atomic model pointer update failed");
            }
            runtime.refresh_inventory().await?;
            Ok(json!({"active":active}))
        }
        Action::UnloadModel => {
            let selected = ModelIdentity {
                model_id: operation.model_id.clone().context("Missing model")?,
                version: operation.version.clone().context("Missing version")?,
            };
            ensure!(
                installed(config, &selected.model_id, &selected.version)?
                    .manifest
                    .digest()?
                    == operation.manifest_sha256,
                "Installed manifest mismatch"
            );
            runtime.stop().await;
            if active.current.as_ref() == Some(&selected) {
                active.previous = active.current.take();
            }
            active.initialized = true;
            save_active(config, &active)?;
            runtime.refresh_inventory().await?;
            Ok(json!({"unloaded":true}))
        }
        Action::DeleteModel => {
            let selected = ModelIdentity {
                model_id: operation.model_id.clone().context("Missing model")?,
                version: operation.version.clone().context("Missing version")?,
            };
            ensure!(
                active.current.as_ref() != Some(&selected),
                "Unload active model before delete"
            );
            if active.previous.as_ref() == Some(&selected) {
                active.previous = None;
                save_active(config, &active)?;
            }
            let path = package_path(config, &selected.model_id, &selected.version)?;
            if path.exists() {
                ensure!(
                    installed(config, &selected.model_id, &selected.version)?
                        .manifest
                        .digest()?
                        == operation.manifest_sha256,
                    "Installed manifest mismatch"
                );
                lifecycle_fs::remove_tree(&path)?;
            }
            runtime.refresh_inventory().await?;
            Ok(json!({"deleted":true}))
        }
        Action::Drain | Action::Resume => {
            runtime.stop().await;
            active.drained = operation.action == Action::Drain;
            save_active(config, &active)?;
            runtime.refresh_inventory().await?;
            Ok(json!({"drained":active.drained}))
        }
        Action::RestartAgent => {
            runtime.stop().await;
            Ok(
                json!({"restart_agent":true,"restart_mode":"worker_subsystem","os_process_restarted":false}),
            )
        }
        Action::UpdateAgent => super::release_update::prepare(config, signed).await,
        Action::FetchPackage | Action::SyncPackage => {
            let transfer = operation.transfer.as_ref().context("Missing package transfer")?;
            transfer.validate()?;
            if operation.action == Action::SyncPackage {
                return super::lan_sync::sync_from_source(config, signed, output, journal).await;
            }
            let placement = super::package_store::prepare(config, transfer, &operation.operation_id)?;
            let downloader = Downloader::new()?;
            let mut downloaded = 0u64;
            if !placement.existing {
                for file in &transfer.recipe.files {
                    let source_id = crate::cluster::packages::file_source_id(&file.path);
                    let grant = operation.sources.get(&source_id).context("Missing signed package source")?;
                    ensure!(grant.url == file.url, "Package source does not match recipe");
                    let model_file = signing::ModelFile { path:file.path.clone(), bytes:file.bytes, sha256:file.sha256.clone(), source_id };
                    downloader.download(config, journal, &operation.operation_id, &model_file, grant, &placement.staging.join(&file.path)).await?;
                    downloaded += file.bytes;
                    progress(journal, output, &operation.operation_id, "downloading", downloaded, Some(transfer.recipe.bytes())).await?;
                }
            }
            let receipt = super::package_store::finish(config, transfer, placement, downloaded, journal)?;
            Ok(json!({"downloaded":true,"receipt":receipt}))
        }
    }
}

async fn restore_previous(runtime: &mut Runtime, previous: &ActiveModels) -> Result<()> {
    runtime.stop().await;
    if let Some(old) = &previous.current {
        runtime.prepare(&old.model_id, &old.version).await?;
        ensure!(
            runtime.healthy(),
            "Previous model runtime did not pass health verification"
        );
    }
    Ok(())
}

fn validate_staging(root: &Path, manifest: &crate::cluster::signing::Manifest) -> Result<()> {
    let expected: HashSet<String> = manifest
        .files
        .iter()
        .map(|file| file.path.clone())
        .chain(Some("forest.manifest.json".into()))
        .collect();
    fn walk(root: &Path, path: &Path, expected: &HashSet<String>) -> Result<()> {
        super::config::reject_links(path)?;
        for entry in std::fs::read_dir(path)? {
            let entry = entry?;
            let path = entry.path();
            super::config::reject_links(&path)?;
            let relative = path
                .strip_prefix(root)?
                .to_str()
                .context("Invalid staging path")?
                .replace('\\', "/");
            if entry.file_type()?.is_dir() {
                ensure!(
                    expected
                        .iter()
                        .any(|file| file.starts_with(&format!("{relative}/"))),
                    "Unexpected staging directory"
                );
                walk(root, &path, expected)?;
            } else {
                ensure!(
                    entry.file_type()?.is_file() && expected.contains(&relative),
                    "Unexpected unsigned staging artifact"
                );
            }
        }
        Ok(())
    }
    walk(root, root, &expected)
}

pub fn verify_release(
    public: &Path,
    manifest: &Path,
    signature: &Path,
    binary: &Path,
) -> Result<()> {
    let key = signing::decode_key(
        std::str::from_utf8(&lifecycle_fs::read(public, 8192)?)?,
        false,
    )?;
    let bytes = lifecycle_fs::read(manifest, 65536)?;
    let signature = lifecycle_fs::read(signature, 64)?;
    use base64::Engine;
    signing::verify(
        &key,
        &bytes,
        &base64::engine::general_purpose::STANDARD.encode(signature),
    )?;
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Release {
        format: String,
        filename: String,
        bytes: u64,
        sha256: String,
    }
    let release: Release = serde_json::from_slice(&bytes)?;
    ensure!(
        release.format == "forest-release-v1"
            && release.filename == "9r-windows-x64.exe"
            && (1..=536870912).contains(&release.bytes),
        "Invalid signed release manifest"
    );
    super::config::validate_digest(&release.sha256.to_ascii_lowercase())?;
    super::config::reject_links(binary)?;
    ensure!(
        std::fs::metadata(binary)?.len() == release.bytes
            && downloads::file_hash(binary)? == release.sha256.to_ascii_lowercase(),
        "Release length or SHA256 mismatch"
    );
    Ok(())
}

#[cfg(test)]
#[path = "operation_tests.rs"]
mod tests;

#[cfg(all(test, unix))]
#[path = "command_tests.rs"]
mod command_tests;
