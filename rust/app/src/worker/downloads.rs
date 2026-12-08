use super::{config::WorkerConfig, journal::Journal, lifecycle_fs};
use crate::cluster::signing::{self, ModelFile, SourceGrant};
use anyhow::{Context, Result, ensure};
use futures_util::StreamExt;
use std::{
    io::{Read, Write},
    path::Path,
    time::Duration,
};

pub(super) struct Downloader {
    client: reqwest::Client,
}

impl Downloader {
    pub fn new() -> Result<Self> {
        Ok(Self {
            client: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(10))
                .read_timeout(Duration::from_secs(20))
                .build()?,
        })
    }

    pub async fn download(
        &self,
        config: &WorkerConfig,
        journal: &mut Journal,
        operation: &str,
        file: &ModelFile,
        grant: &SourceGrant,
        destination: &Path,
    ) -> Result<()> {
        let initial = signing::https_url(&grant.url)?;
        let url = if initial.host_str() == Some("huggingface.co") {
            crate::cluster::packages::public_url(&grant.url)?
        } else {
            signing::approved_url(&grant.url, &config.lifecycle.repository_bases)?
        };
        super::config::reject_links(destination)?;
        let parent = destination.parent().context("Missing artifact parent")?;
        std::fs::create_dir_all(parent)?;
        super::config::reject_links(parent)?;
        for attempt in 0..3 {
            ensure!(
                chrono::Utc::now().timestamp() < grant.expires_at,
                "Artifact authorization expired"
            );
            if self
                .attempt(config, journal, operation, file, destination, &url)
                .await
                .is_ok()
            {
                return Ok(());
            }
            if attempt < 2 {
                tokio::time::sleep(Duration::from_millis(100 * (attempt + 1))).await;
            }
        }
        anyhow::bail!("Artifact download failed verification, transport or storage checks")
    }

    async fn request(&self, config: &WorkerConfig, initial: &url::Url, range: Option<String>) -> Result<reqwest::Response> {
        let huggingface = initial.host_str() == Some("huggingface.co");
        let mut url = initial.clone();
        for _ in 0..6 {
            let mut request = self.client.get(url.clone());
            if let Some(range) = &range { request = request.header(reqwest::header::RANGE, range); }
            let response = request.send().await.map_err(|_| anyhow::anyhow!("Artifact request failed"))?;
            if !response.status().is_redirection() { return Ok(response); }
            let location = response.headers().get(reqwest::header::LOCATION).and_then(|value| value.to_str().ok()).context("Artifact redirect missing location")?;
            url = url.join(location)?;
            signing::https_url(url.as_str())?;
            if huggingface {
                ensure!(crate::cluster::packages::hf_host(url.host_str().unwrap_or_default()) && url.port().is_none_or(|port| port == 443), "Artifact redirect host rejected");
            } else {
                signing::approved_url(url.as_str(), &config.lifecycle.repository_bases)?;
            }
        }
        anyhow::bail!("Artifact redirect limit exceeded")
    }

    async fn attempt(
        &self,
        config: &WorkerConfig,
        journal: &mut Journal,
        operation: &str,
        file: &ModelFile,
        destination: &Path,
        url: &url::Url,
    ) -> Result<()> {
        super::config::reject_links(destination)?;
        let mut offset = if destination.exists() {
            let metadata = std::fs::metadata(destination)?;
            ensure!(
                metadata.is_file() && !metadata.permissions().readonly(),
                "Invalid staging artifact"
            );
            metadata.len()
        } else {
            0
        };
        let checkpoint = journal.download_checkpoint(operation, &file.path)?;
        if offset > file.bytes
            || checkpoint.is_none_or(|checkpoint| checkpoint.bytes_downloaded != offset)
        {
            truncate(destination)?;
            offset = 0;
        }
        if offset == file.bytes {
            if file_hash_async(destination).await? == file.sha256 {
                return Ok(());
            }
            truncate(destination)?;
            offset = 0;
        }
        if offset > 0 {
            let response = self.request(config, url, Some(format!("bytes=0-{}", offset - 1))).await?;
            let valid = self
                .compare_prefix(config, response, destination, offset, file.bytes)
                .await
                .unwrap_or(false);
            if !valid {
                truncate(destination)?;
                offset = 0;
            }
        }
        let response = self.request(config, url, (offset > 0).then(|| format!("bytes={offset}-"))).await?;
        ensure!(
            if offset > 0 {
                response.status() == reqwest::StatusCode::PARTIAL_CONTENT
            } else {
                response.status() == reqwest::StatusCode::OK
            },
            "Artifact redirect or status rejected"
        );
        if offset > 0 {
            ensure!(
                response
                    .headers()
                    .get(reqwest::header::CONTENT_RANGE)
                    .and_then(|value| value.to_str().ok())
                    == Some(&format!("bytes {offset}-{}/{}", file.bytes - 1, file.bytes)),
                "Invalid artifact range"
            );
        }
        ensure!(
            response
                .content_length()
                .is_none_or(|length| length == file.bytes - offset),
            "Artifact response length mismatch"
        );
        let mut output = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(destination)?;
        let mut stream = response.bytes_stream();
        let start = tokio::time::Instant::now();
        let mut received = 0u64;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| anyhow::anyhow!("Artifact response interrupted"))?;
            received = received
                .checked_add(chunk.len() as u64)
                .context("Artifact size overflow")?;
            ensure!(
                offset + received <= file.bytes,
                "Artifact exceeds signed length"
            );
            ensure!(
                super::telemetry::disk_free_bytes(destination.parent().context("Missing artifact parent")?)? > chunk.len() as u64 + 1024 * 1024,
                "Insufficient artifact storage"
            );
            output
                .write_all(&chunk)
                .map_err(|_| anyhow::anyhow!("Artifact storage write failed"))?;
            output
                .sync_data()
                .map_err(|_| anyhow::anyhow!("Artifact storage synchronization failed"))?;
            journal.checkpoint(operation, &file.path, offset + received, None)?;
            throttle(start, received, config.lifecycle.max_bytes_per_second).await;
        }
        output.sync_all()?;
        ensure!(
            offset + received == file.bytes,
            "Artifact signed length mismatch"
        );
        if file_hash_async(destination).await? != file.sha256 {
            drop(output);
            truncate(destination)?;
            journal.checkpoint(operation, &file.path, 0, None)?;
            anyhow::bail!("Artifact SHA256 mismatch");
        }
        Ok(())
    }

    async fn compare_prefix(
        &self,
        config: &WorkerConfig,
        response: reqwest::Response,
        path: &Path,
        offset: u64,
        total: u64,
    ) -> Result<bool> {
        if response.status() != reqwest::StatusCode::PARTIAL_CONTENT
            || response
                .headers()
                .get(reqwest::header::CONTENT_RANGE)
                .and_then(|value| value.to_str().ok())
                != Some(&format!("bytes 0-{}/{total}", offset - 1))
            || response
                .content_length()
                .is_some_and(|length| length != offset)
        {
            return Ok(false);
        }
        let expected = file_hash_async(path).await?;
        let mut digest = ring::digest::Context::new(&ring::digest::SHA256);
        let mut stream = response.bytes_stream();
        let mut received = 0u64;
        let start = tokio::time::Instant::now();
        while let Some(chunk) = stream.next().await {
            let chunk =
                chunk.map_err(|_| anyhow::anyhow!("Artifact prefix response interrupted"))?;
            received += chunk.len() as u64;
            ensure!(received <= offset, "Artifact prefix exceeds range");
            digest.update(&chunk);
            throttle(start, received, config.lifecycle.max_bytes_per_second).await;
        }
        let actual: String = digest
            .finish()
            .as_ref()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        Ok(received == offset && actual == expected)
    }
}

async fn throttle(start: tokio::time::Instant, bytes: u64, rate: u64) {
    tokio::time::sleep_until(start + Duration::from_secs_f64(bytes as f64 / rate as f64)).await;
}

fn truncate(path: &Path) -> Result<()> {
    super::config::reject_links(path)?;
    std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(path)?
        .sync_all()?;
    Ok(())
}

pub(super) fn file_hash(path: &Path) -> Result<String> {
    super::config::reject_links(path)?;
    let mut file = std::fs::File::open(path)?;
    ensure!(
        file.metadata()?.is_file(),
        "Artifact must be a regular file"
    );
    let mut digest = ring::digest::Context::new(&ring::digest::SHA256);
    let mut buffer = [0u8; 65536];
    loop {
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        digest.update(&buffer[..count]);
    }
    Ok(digest
        .finish()
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect())
}

async fn file_hash_async(path: &Path) -> Result<String> {
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || file_hash(&path)).await?
}

pub(super) fn storage_check(config: &WorkerConfig, additional: u64) -> Result<()> {
    let usage = lifecycle_fs::usage(&config.root.join("models"))?
        .checked_add(lifecycle_fs::usage(&config.root.join("staging"))?)
        .context("Storage overflow")?;
    ensure!(
        usage
            .checked_add(additional)
            .is_some_and(|total| total <= config.lifecycle.max_storage_bytes),
        "Lifecycle storage quota exceeded"
    );
    ensure!(
        super::telemetry::disk_free_bytes(&config.root)?
            > additional.saturating_add(16 * 1024 * 1024),
        "Insufficient free disk space"
    );
    Ok(())
}

#[cfg(test)]
#[path = "download_tests.rs"]
mod tests;
