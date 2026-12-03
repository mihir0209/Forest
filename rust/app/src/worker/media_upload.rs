use super::{Artifact, MAX_OUTPUT_BYTES, safe_identity};
use crate::worker::config::WorkerConfig;
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{path::Path, time::Duration};

pub async fn upload_artifacts(
    config: &WorkerConfig,
    worker: &str,
    session: &str,
    token: &str,
    job: &str,
    attempt: &str,
    artifacts: Vec<Artifact>,
) -> Result<Value> {
    ensure!(
        !artifacts.is_empty() && artifacts.len() <= 32,
        "Media output count outside allowed range"
    );
    let base = media_api_base(&config.control_url)?;
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(90))
        .build()?;
    let mut receipts = Vec::new();
    for artifact in artifacts {
        ensure!(
            artifact.index <= 31
                && matches!(
                    artifact.format.as_str(),
                    "png" | "jpg" | "jpeg" | "webp" | "mp4" | "webm"
                )
                && artifact.path
                    == config
                        .root
                        .join("outputs")
                        .join(job)
                        .join(attempt)
                        .join(format!("{}.{}", artifact.index, artifact.format)),
            "Media upload path escaped its job and attempt"
        );
        ensure!(
            artifact.bytes > 0
                && artifact.bytes <= MAX_OUTPUT_BYTES
                && safe_identity(job)
                && safe_identity(attempt),
            "Invalid media upload identity"
        );
        crate::worker::config::reject_links(&artifact.path)?;
        let path = artifact.path.clone();
        let expected_hash = artifact.sha256.clone();
        let expected_bytes = artifact.bytes;
        tokio::task::spawn_blocking(move || verify_artifact(&path, expected_bytes, &expected_hash))
            .await??;
        let resource_type = if matches!(artifact.format.as_str(), "mp4" | "webm") {
            "video"
        } else {
            "image"
        };
        let authorization = json!({"job_id":job,"attempt_id":attempt,"sha256":artifact.sha256,"bytes":artifact.bytes,"resource_type":resource_type,"format":artifact.format,"artifact_index":artifact.index});
        let mut uploaded = false;
        let mut grant_id = String::new();
        let mut asset_id = String::new();
        for retry in 0..3 {
            let grant = post_master(
                &client,
                &format!("{base}/v1/worker/media-upload"),
                worker,
                session,
                token,
                Some(&authorization),
            )
            .await?;
            grant_id = grant["grant_id"]
                .as_str()
                .filter(|id| safe_identity(id))
                .context("Invalid upload grant identity")?
                .to_owned();
            asset_id = grant["asset_id"]
                .as_str()
                .filter(|id| safe_identity(id))
                .context("Invalid upload asset identity")?
                .to_owned();
            let target = grant.get("upload").context("Upload target missing")?;
            let url = target["url"].as_str().context("Upload URL missing")?;
            let parsed = url::Url::parse(url)?;
            ensure!(
                parsed.scheme() == "https"
                    || base.starts_with("http://127.0.0.1")
                        && parsed.scheme() == "http"
                        && parsed
                            .host_str()
                            .and_then(|host| host.parse::<std::net::IpAddr>().ok())
                            .is_some_and(|ip| ip.is_loopback()),
                "Presigned storage URL must use HTTPS"
            );
            let mut request = client
                .put(parsed)
                .header(reqwest::header::CONTENT_LENGTH, artifact.bytes);
            for header in target["headers"]
                .as_array()
                .context("Upload headers missing")?
            {
                let name = header[0].as_str().context("Invalid upload header")?;
                let value = header[1].as_str().context("Invalid upload header")?;
                ensure!(
                    [
                        "content-length",
                        "content-type",
                        "if-none-match",
                        "x-amz-checksum-sha256"
                    ]
                    .contains(&name),
                    "Unexpected presigned upload header"
                );
                request = request.header(name, value);
            }
            let file = tokio::fs::File::open(&artifact.path).await?;
            let stream = tokio_util::io::ReaderStream::new(file);
            match request
                .body(reqwest::Body::wrap_stream(stream))
                .send()
                .await
            {
                Ok(response)
                    if response.status().is_success()
                        || response.status() == reqwest::StatusCode::PRECONDITION_FAILED =>
                {
                    uploaded = true;
                    break;
                }
                Ok(response) if response.status().is_server_error() => {
                    tokio::time::sleep(Duration::from_millis(150 * (retry + 1))).await
                }
                Ok(_) => break,
                Err(_) if retry < 2 => {
                    tokio::time::sleep(Duration::from_millis(150 * (retry + 1))).await
                }
                Err(error) => return Err(error.into()),
            }
        }
        ensure!(uploaded, "Storage upload failed after bounded retries");
        let receipt = post_master(
            &client,
            &format!("{base}/v1/worker/media-upload/{grant_id}/receipt"),
            worker,
            session,
            token,
            None,
        )
        .await?;
        ensure!(
            receipt["durable"] == true && receipt["asset_id"] == asset_id,
            "Master media receipt mismatch"
        );
        tokio::fs::remove_file(&artifact.path).await?;
        receipts.push(json!({"grant_id":grant_id,"asset_id":asset_id,"resource_type":resource_type,"format":artifact.format,"bytes":artifact.bytes}));
    }
    ensure!(!receipts.is_empty(), "No verified media receipts");
    Ok(json!({"media":receipts}))
}

async fn post_master(
    client: &reqwest::Client,
    url: &str,
    worker: &str,
    session: &str,
    token: &str,
    body: Option<&Value>,
) -> Result<Value> {
    for retry in 0..3 {
        let mut request = client
            .post(url)
            .headers(worker_headers(worker, session, token)?);
        if let Some(body) = body {
            request = request.json(body);
        }
        match request.send().await {
            Ok(response) if response.status().is_success() => {
                return crate::worker::runtime::bounded_json(response, 65_536).await;
            }
            Ok(response) if !response.status().is_server_error() => {
                anyhow::bail!("Master rejected scoped media request")
            }
            _ => (),
        }
        if retry < 2 {
            tokio::time::sleep(Duration::from_millis(150 * (retry + 1))).await;
        }
    }
    anyhow::bail!("Master media request failed after bounded retries")
}

fn worker_headers(worker: &str, session: &str, token: &str) -> Result<reqwest::header::HeaderMap> {
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(
        reqwest::header::AUTHORIZATION,
        reqwest::header::HeaderValue::from_str(&format!("Bearer {token}"))?,
    );
    headers.insert(
        "x-worker-id",
        reqwest::header::HeaderValue::from_str(worker)?,
    );
    headers.insert(
        "x-worker-session",
        reqwest::header::HeaderValue::from_str(session)?,
    );
    Ok(headers)
}

fn media_api_base(control: &str) -> Result<String> {
    let mut url = url::Url::parse(control)?;
    match url.scheme() {
        "wss" => url
            .set_scheme("https")
            .map_err(|_| anyhow::anyhow!("Invalid control URL scheme"))?,
        "ws" => {
            ensure!(
                url.host_str()
                    .and_then(|host| host.parse::<std::net::IpAddr>().ok())
                    .is_some_and(|ip| ip.is_loopback()),
                "Plain HTTP media API allowed only for loopback tests"
            );
            url.set_scheme("http")
                .map_err(|_| anyhow::anyhow!("Invalid control URL scheme"))?
        }
        _ => anyhow::bail!("Invalid worker control URL"),
    }
    url.set_path("");
    url.set_query(None);
    url.set_fragment(None);
    Ok(url.origin().ascii_serialization())
}

fn verify_artifact(path: &Path, expected_bytes: u64, expected_hash: &str) -> Result<()> {
    use std::io::Read;
    crate::worker::config::reject_links(path)?;
    let mut file = std::fs::File::open(path)?;
    let metadata = file.metadata()?;
    ensure!(
        metadata.is_file() && metadata.len() == expected_bytes,
        "Output changed before upload"
    );
    let mut digest = ring::digest::Context::new(&ring::digest::SHA256);
    let mut buffer = [0u8; 65_536];
    loop {
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        digest.update(&buffer[..count]);
    }
    ensure!(
        digest
            .finish()
            .as_ref()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
            == expected_hash,
        "Output hash changed before upload"
    );
    Ok(())
}
