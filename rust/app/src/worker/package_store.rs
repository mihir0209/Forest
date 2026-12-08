use super::{config::{WorkerConfig, reject_links}, downloads::file_hash, journal::Journal, lifecycle_fs};
use crate::cluster::{packages::{Location, Recipe, Transfer}, signing};
use anyhow::{Context, Result, ensure};
use std::path::{Path, PathBuf};

pub(super) struct Placement { pub destination: PathBuf, pub staging: PathBuf, pub existing: bool }

pub(super) fn verify(path: &Path, recipe: &Recipe) -> Result<()> {
    let marker: Recipe = serde_json::from_slice(&lifecycle_fs::read(&path.join("forest.package.json"), 160_000)?)?;
    ensure!(&marker == recipe, "Stored path contains a different package");
    for file in &recipe.files {
        let path = path.join(&file.path);
        reject_links(&path)?;
        ensure!(std::fs::metadata(&path)?.len() == file.bytes && file_hash(&path)? == file.sha256, "Stored package verification failed");
    }
    Ok(())
}

pub(super) fn prepare(config: &WorkerConfig, transfer: &Transfer, operation: &str) -> Result<Placement> {
    transfer.validate()?; signing::identity(operation)?;
    let root = config.lifecycle.storage_roots.get(&transfer.storage_root).context("Unknown worker storage root")?;
    let root = config.root.join(root);
    reject_links(&root)?;
    std::fs::create_dir_all(&root)?;
    let destination = root.join(&transfer.path);
    reject_links(&destination)?;
    let staging = root.join(format!(".forest-staging-{operation}"));
    reject_links(&staging)?;
    if destination.exists() {
        verify(&destination, &transfer.recipe)?;
        return Ok(Placement { destination, staging, existing:true });
    }
    let mut used = lifecycle_fs::usage(&config.root.join("staging"))?;
    for path in config.lifecycle.storage_roots.values() { used = used.checked_add(lifecycle_fs::usage(&config.root.join(path))?).context("Storage accounting overflow")?; }
    ensure!(used.checked_add(transfer.recipe.bytes()).is_some_and(|bytes| bytes <= config.lifecycle.max_storage_bytes), "Package storage quota exceeded");
    ensure!(super::telemetry::disk_free_bytes(&root)? > transfer.recipe.bytes().saturating_add(16*1024*1024), "Insufficient package disk space");
    if staging.exists() {
        let marker: Recipe = serde_json::from_slice(&lifecycle_fs::read(&staging.join("forest.package.json"), 160_000)?)?;
        ensure!(marker == transfer.recipe, "Staging recipe collision");
    } else {
        std::fs::create_dir(&staging)?;
        super::secrets::restrict_access(&staging)?;
        lifecycle_fs::atomic(&staging.join("forest.package.json"), &serde_json::to_vec(&transfer.recipe)?)?;
    }
    Ok(Placement { destination, staging, existing:false })
}

#[cfg(test)]
#[path = "package_store_tests.rs"]
mod tests;

pub(super) fn finish(config: &WorkerConfig, transfer: &Transfer, placement: Placement, bytes: u64, journal: &mut Journal) -> Result<Location> {
    if !placement.existing {
        verify(&placement.staging, &transfer.recipe)?;
        reject_links(&placement.destination)?;
        ensure!(!placement.destination.exists(), "Destination path appeared during transfer");
        std::fs::create_dir_all(placement.destination.parent().context("Missing package parent")?)?;
        reject_links(&placement.destination)?;
        lifecycle_fs::immutable_tree(&placement.staging)?;
        std::fs::rename(&placement.staging, &placement.destination)?;
        lifecycle_fs::sync_parent(&placement.destination)?;
    }
    let receipt = Location { worker_id:config.worker_id.clone(), package_sha256:transfer.recipe.digest()?, storage_root:transfer.storage_root.clone(), path:transfer.path.clone(), resolved_path:placement.destination.to_str().context("Non-Unicode destination")?.into(), recipe:transfer.recipe.clone(), source_worker_id:transfer.source.as_ref().map(|source| source.worker_id.clone()), transferred_bytes:bytes, verified_at:chrono::Utc::now().to_rfc3339() };
    receipt.matches(transfer, &config.worker_id)?;
    let path = config.root.join("state/model-locations.json");
    let mut receipts: Vec<Location> = if path.exists() { serde_json::from_slice(&lifecycle_fs::read(&path, 2_000_000)?)? } else { Vec::new() };
    receipts.retain(|entry| !(entry.storage_root == receipt.storage_root && entry.path == receipt.path));
    ensure!(receipts.len() < 1000, "Too many stored model locations");
    receipts.push(receipt.clone());
    lifecycle_fs::atomic(&path, &serde_json::to_vec_pretty(&receipts)?)?;
    journal.record_location(&receipt)?;
    Ok(receipt)
}
