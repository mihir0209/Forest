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
                    "png"
                        | "jpg"
                        | "jpeg"
                        | "webp"
                        | "mp4"
                        | "webm"
                        | "mp3"
                        | "wav"
                        | "flac"
                        | "aac"
                        | "opus"
                        | "ogg"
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
        let resource_type = if matches!(
            artifact.format.as_str(),
            "mp3" | "wav" | "flac" | "aac" | "opus" | "ogg"
        ) {
            "audio"
        } else if matches!(artifact.format.as_str(), "mp4" | "webm") {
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
            let request = client
                .put(parsed)
                .headers(upload_headers(target, artifact.bytes)?);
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

fn upload_headers(target: &Value, bytes: u64) -> Result<reqwest::header::HeaderMap> {
    let mut headers = reqwest::header::HeaderMap::new();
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
        let name = reqwest::header::HeaderName::from_bytes(name.as_bytes())?;
        let value = reqwest::header::HeaderValue::from_str(value)?;
        ensure!(
            headers.insert(name, value).is_none(),
            "Duplicate presigned upload header"
        );
    }
    ensure!(
        headers
            .get(reqwest::header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            == Some(bytes.to_string().as_str()),
        "Signed upload length does not match verified artifact"
    );
    Ok(headers)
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

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn signed_upload_headers_reject_wrong_missing_or_duplicate_lengths() {
        for headers in [
            json!([["content-length", "19"]]),
            json!([["content-type", "image/png"]]),
            json!([["content-length", "18"], ["content-length", "18"]]),
            json!([["content-length", "018"]]),
        ] {
            assert!(upload_headers(&json!({"headers":headers}), 18).is_err());
        }
        let headers = upload_headers(&json!({"headers":[["content-length","18"],["content-type","image/png"],["if-none-match","*"]]}), 18).unwrap();
        assert_eq!(
            headers
                .get_all(reqwest::header::CONTENT_LENGTH)
                .iter()
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn signed_put_emits_one_content_length_on_the_wire() {
        let bytes = b"\x89PNG\r\n\x1a\nwire image";
        let root = std::env::temp_dir().join(format!(
            "forest-upload-wire-{}",
            crate::cluster::protocol::identifier()
        ));
        let path = root.join("outputs/job/attempt/0.png");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, bytes).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let storage = format!("http://{}/object", listener.local_addr().unwrap());
        let wire = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let end = loop {
                request.push(socket.read_u8().await.unwrap());
                assert!(request.len() < 16384);
                if request.ends_with(b"\r\n\r\n") {
                    break request.len();
                }
            };
            let mut body = vec![0; bytes.len()];
            socket.read_exact(&mut body).await.unwrap();
            assert_eq!(body, bytes);
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            String::from_utf8(request[..end].to_vec()).unwrap()
        });
        let master = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let control = format!("ws://{}", master.local_addr().unwrap());
        let app = axum::Router::new()
            .route("/v1/worker/media-upload", axum::routing::post(move || {
                let storage = storage.clone();
                async move { axum::Json(json!({"grant_id":"grant","asset_id":"asset","upload":{"url":storage,"headers":[["content-length",bytes.len().to_string()],["content-type","image/png"],["if-none-match","*"]]}})) }
            }))
            .route("/v1/worker/media-upload/grant/receipt", axum::routing::post(|| async { axum::Json(json!({"durable":true,"asset_id":"asset"})) }));
        let server = tokio::spawn(async move { axum::serve(master, app).await.unwrap() });
        let mut config =
            WorkerConfig::new("PC01", "wss://master.example/ws/v1/workers", root.clone()).unwrap();
        config.control_url = control;
        upload_artifacts(
            &config,
            "PC01",
            "session",
            "credential",
            "job",
            "attempt",
            vec![Artifact {
                path,
                format: "png".into(),
                bytes: bytes.len() as u64,
                sha256: crate::cluster::signing::sha256(bytes),
                index: 0,
            }],
        )
        .await
        .unwrap();
        let request = wire.await.unwrap();
        server.abort();
        std::fs::remove_dir_all(root).unwrap();
        let lengths = request
            .lines()
            .filter_map(|line| line.split_once(':'))
            .filter(|(name, _)| name.eq_ignore_ascii_case("content-length"))
            .collect::<Vec<_>>();
        assert_eq!(
            lengths.len(),
            1,
            "each signed header must be serialized once: {request}"
        );
        assert_eq!(lengths[0].1.trim(), bytes.len().to_string());
    }
}
