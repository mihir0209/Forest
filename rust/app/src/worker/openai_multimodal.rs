use super::*;
use crate::worker::comfyui::Artifact;
use base64::Engine;
use std::{
    net::{IpAddr, SocketAddr},
    path::Path,
};
use tokio::io::AsyncWriteExt;

const MAX_ARTIFACT: usize = 64 * 1024 * 1024;
const MAX_MEDIA_JSON: usize = 90 * 1024 * 1024;

impl EndpointRuntime {
    pub async fn embedding(&self, mut input: Value) -> Result<Value> {
        ensure!(
            self.profile.supports("embedding"),
            "Endpoint embedding capability unavailable"
        );
        crate::worker::endpoint_config::validate_request("embedding", &input)?;
        input["model"] = json!(self.profile.upstream_model);
        let response = self
            .client
            .post(self.url("embeddings"))
            .json(&input)
            .send()
            .await
            .map_err(|_| anyhow::anyhow!("Endpoint embedding transport failed"))?;
        if !response.status().is_success() {
            return Err(rejected(response).await);
        }
        ensure!(json_content(&response), "Endpoint embedding JSON required");
        let value = super::super::bounded_json(response, crate::cluster::embeddings::RESULT_LIMIT)
            .await
            .map_err(|_| anyhow::anyhow!("Endpoint embedding invalid or oversized"))?;
        self.identity(&value)?;
        let mut result = crate::cluster::embeddings::result(
            &value,
            &input,
            value["model"].as_str().unwrap_or_default(),
        )?;
        result["model"] = json!(format!(
            "cluster/{}@{}",
            self.profile.model_id, self.profile.version
        ));
        Ok(result)
    }

    pub async fn media(
        &self,
        workload: &str,
        mut input: Value,
        root: &Path,
        job: &str,
        attempt: &str,
        output: &mpsc::Sender<Value>,
    ) -> Result<Vec<Artifact>> {
        ensure!(
            self.profile.supports(workload),
            "Endpoint media capability unavailable"
        );
        crate::worker::endpoint_config::validate_request(workload, &input)?;
        ensure!(
            crate::cluster::signing::identity(job).is_ok()
                && crate::cluster::signing::identity(attempt).is_ok(),
            "Invalid endpoint output identity"
        );
        let path = match workload {
            "image" => "images/generations",
            "video" => "videos/generations",
            "audio" => "audio/speech",
            _ => anyhow::bail!("Unsupported endpoint media workload"),
        };
        input["model"] = json!(self.profile.upstream_model);
        input.as_object_mut().unwrap().remove("operation");
        input
            .as_object_mut()
            .unwrap()
            .retain(|_, value| !value.is_null());
        let requested_format = match workload {
            "image" => input["output_format"].as_str(),
            "audio" => Some(input["response_format"].as_str().unwrap_or("mp3")),
            _ => None,
        };
        output
            .send(json!({"_job_progress":{"stage":"generating","progress":0}}))
            .await
            .context("Output receiver closed")?;
        let response = self
            .client
            .post(self.url(path))
            .json(&input)
            .send()
            .await
            .map_err(|_| anyhow::anyhow!("Endpoint generation transport failed"))?;
        if !response.status().is_success() {
            return Err(rejected(response).await);
        }
        if workload == "audio" || !json_content(&response) {
            ensure!(
                workload != "image" || input["n"].as_u64().unwrap_or(1) == 1,
                "Binary image output count mismatch"
            );
            let format = response_format(&response, workload, requested_format)?;
            return Ok(vec![
                write_response(response, root, job, attempt, 0, &format).await?,
            ]);
        }
        let mut value = super::super::bounded_json(response, MAX_MEDIA_JSON)
            .await
            .map_err(|_| anyhow::anyhow!("Endpoint media JSON invalid or oversized"))?;
        ensure!(
            value.get("error").is_none(),
            "Endpoint returned media error"
        );
        if value.get("model").is_some() {
            self.identity(&value)?;
        }
        if workload == "video" {
            let id = value["id"].as_str().unwrap_or_default().to_owned();
            if video_pending(&value)?
                || (value.get("data").is_none()
                    && value.get("url").is_none()
                    && value["output"]["url"].is_null())
            {
                ensure!(!id.is_empty() && id.len() <= 128 && id.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-')), "Endpoint video handle invalid");
                for _ in 0..120 {
                    match value["status"].as_str().unwrap_or_default() {
                        "completed" | "succeeded" => break,
                        "failed" | "cancelled" | "canceled" => {
                            anyhow::bail!("Endpoint video generation failed")
                        }
                        "queued" | "pending" | "processing" | "in_progress" | "running" => (),
                        _ => anyhow::bail!("Endpoint video status invalid"),
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    let response = self
                        .client
                        .get(self.url(&format!("videos/{id}")))
                        .send()
                        .await
                        .map_err(|_| anyhow::anyhow!("Endpoint video polling transport failed"))?;
                    if !response.status().is_success() {
                        return Err(rejected(response).await);
                    }
                    ensure!(
                        json_content(&response),
                        "Endpoint video status JSON required"
                    );
                    value = super::super::bounded_json(response, 65536)
                        .await
                        .map_err(|_| {
                            anyhow::anyhow!("Endpoint video status invalid or oversized")
                        })?;
                    ensure!(
                        value.get("error").is_none(),
                        "Endpoint returned video error"
                    );
                    if value.get("model").is_some() {
                        self.identity(&value)?;
                    }
                    ensure!(
                        value.get("id").is_none_or(|value| value == &id),
                        "Endpoint video handle changed"
                    );
                }
                ensure!(
                    ["completed", "succeeded"]
                        .contains(&value["status"].as_str().unwrap_or_default()),
                    "Endpoint video polling deadline exceeded"
                );
            }
        }
        let items = if let Some(items) = value["data"].as_array() {
            items.clone()
        } else if value["url"].is_string() {
            vec![json!({"url":value["url"]})]
        } else if value["output"]["url"].is_string() {
            vec![json!({"url":value["output"]["url"]})]
        } else {
            anyhow::bail!("Endpoint returned no media outputs");
        };
        let expected = if workload == "image" {
            input["n"].as_u64().unwrap_or(1) as usize
        } else {
            1
        };
        ensure!(
            items.len() == expected && items.len() <= 4,
            "Endpoint output count mismatch"
        );
        let mut artifacts = Vec::new();
        for (index, item) in items.into_iter().enumerate() {
            let artifact = if let Some(encoded) = item["b64_json"].as_str() {
                ensure!(
                    item.get("url").is_none() && encoded.len() <= (MAX_ARTIFACT + 2) / 3 * 4,
                    "Endpoint inline artifact invalid or oversized"
                );
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(encoded)
                    .map_err(|_| anyhow::anyhow!("Endpoint media base64 invalid"))?;
                let format =
                    sniff_format(&bytes, workload).context("Endpoint media signature invalid")?;
                ensure!(
                    requested_format.is_none_or(|requested| requested == format),
                    "Endpoint {workload} format mismatch"
                );
                write_bytes(&bytes, root, job, attempt, index as u32, format).await?
            } else {
                let url = item["url"].as_str().context("Endpoint media URL missing")?;
                let response = self.artifact_response(url).await?;
                let format = response_format(&response, workload, requested_format)?;
                write_response(response, root, job, attempt, index as u32, &format).await?
            };
            artifacts.push(artifact);
        }
        output
            .send(json!({"_job_progress":{"stage":"uploading","progress":90}}))
            .await
            .context("Output receiver closed")?;
        Ok(artifacts)
    }

    async fn artifact_response(&self, text: &str) -> Result<reqwest::Response> {
        ensure!(
            text.len() <= 8192
                && !text
                    .chars()
                    .any(|character| character.is_control() || character.is_whitespace())
                && !text.contains('\\'),
            "Invalid artifact URL"
        );
        let url = url::Url::parse(text)?;
        let origin = url.origin().ascii_serialization();
        let approved = self
            .profile
            .artifact_origins
            .iter()
            .any(|allowed| allowed == &origin);
        ensure!(
            approved
                && url.username().is_empty()
                && url.fragment().is_none()
                && !text.split_once("://").is_none_or(|(_, rest)| rest
                    .split('/')
                    .next()
                    .unwrap_or_default()
                    .contains('@')),
            "Artifact origin is not locally approved"
        );
        let upstream = crate::worker::endpoint_config::endpoint_url(&self.profile.base_url)?;
        let local_test = url.scheme() == "http"
            && upstream.scheme() == "http"
            && origin == upstream.origin().ascii_serialization();
        ensure!(
            url.scheme() == "https" || local_test,
            "Artifact requires HTTPS"
        );
        let host = url
            .host_str()
            .context("Artifact host required")?
            .trim_matches(['[', ']']);
        let port = url
            .port_or_known_default()
            .context("Artifact port required")?;
        let addresses: Vec<SocketAddr> = tokio::net::lookup_host((host, port))
            .await
            .map_err(|_| anyhow::anyhow!("Artifact DNS resolution failed"))?
            .collect();
        ensure!(
            !addresses.is_empty()
                && addresses.len() <= 32
                && addresses
                    .iter()
                    .all(|address| public_ip(address.ip())
                        || local_test && address.ip().is_loopback()),
            "Artifact destination is not a public address"
        );
        // This client has no endpoint default headers: bearer credentials never accompany downloads.
        let client = client_builder()
            .timeout(Duration::from_secs(90))
            .resolve_to_addrs(host, &addresses)
            .build()?;
        let response = client
            .get(url)
            .send()
            .await
            .map_err(|_| anyhow::anyhow!("Artifact download failed"))?;
        ensure!(
            response.status().is_success(),
            "Artifact rejected or redirect forbidden"
        );
        Ok(response)
    }
}

/// A provider failure can include an output URL; that URL must never imply success.
fn video_pending(value: &Value) -> Result<bool> {
    ensure!(
        value.get("error").is_none(),
        "Endpoint returned video error"
    );
    match value.get("status") {
        None => Ok(false),
        Some(Value::String(status)) => match status.as_str() {
            "completed" | "succeeded" => Ok(false),
            "queued" | "pending" | "processing" | "in_progress" | "running" => Ok(true),
            "failed" | "cancelled" | "canceled" => {
                anyhow::bail!("Endpoint video generation failed")
            }
            _ => anyhow::bail!("Endpoint video status invalid"),
        },
        _ => anyhow::bail!("Endpoint video status invalid"),
    }
}

fn public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let [a, b, c, _] = ip.octets();
            !ip.is_private()
                && !ip.is_loopback()
                && !ip.is_link_local()
                && !ip.is_unspecified()
                && !ip.is_broadcast()
                && !ip.is_documentation()
                && !ip.is_multicast()
                && a != 0
                && a < 224
                && !(a == 100 && (64..=127).contains(&b))
                && !(a == 198 && (b == 18 || b == 19))
                && !(a == 192 && b == 0)
                && !(a == 192 && b == 88 && c == 99)
        }
        IpAddr::V6(ip) => ip
            .to_ipv4_mapped()
            .map(|ip| public_ip(IpAddr::V4(ip)))
            .unwrap_or_else(|| {
                let segments = ip.segments();
                (segments[0] & 0xe000) == 0x2000
                    && !(segments[0] == 0x2001 && segments[1] <= 0x1ff)
                    && !(segments[0] == 0x2001 && segments[1] == 0xdb8)
                    && segments[0] != 0x2002
            }),
    }
}

fn response_format(
    response: &reqwest::Response,
    workload: &str,
    requested: Option<&str>,
) -> Result<String> {
    let mime = response
        .headers()
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .split(';')
        .next()
        .unwrap_or_default()
        .trim();
    let format = match (workload, mime) {
        ("image", "image/png") => "png",
        ("image", "image/jpeg") => "jpeg",
        ("image", "image/webp") => "webp",
        ("video", "video/mp4") => "mp4",
        ("video", "video/webm") => "webm",
        ("audio", "audio/mpeg" | "audio/mp3") => "mp3",
        ("audio", "audio/wav" | "audio/x-wav") => "wav",
        ("audio", "audio/flac") => "flac",
        ("audio", "audio/aac") => "aac",
        ("audio", "audio/opus") => "opus",
        ("audio", "audio/ogg") => "ogg",
        ("audio", "audio/webm") => "webm",
        _ => anyhow::bail!("Endpoint media type invalid"),
    };
    ensure!(
        requested.is_none_or(|requested| requested == format),
        "Endpoint {workload} format mismatch"
    );
    Ok(format.into())
}

fn sniff_format(bytes: &[u8], workload: &str) -> Option<&'static str> {
    let formats: &[&str] = match workload {
        "image" => &["png", "jpeg", "webp"],
        "video" => &["mp4", "webm"],
        "audio" => &["mp3", "wav", "flac", "aac", "ogg", "webm"],
        _ => return None,
    };
    formats
        .iter()
        .copied()
        .find(|format| crate::media::validation::valid_magic(format, bytes))
}

async fn output_file(
    root: &Path,
    job: &str,
    attempt: &str,
    index: u32,
    format: &str,
) -> Result<(std::path::PathBuf, tokio::fs::File)> {
    let directory = root.join("outputs").join(job).join(attempt);
    crate::worker::config::reject_links(&directory)?;
    tokio::fs::create_dir_all(&directory).await?;
    crate::worker::config::reject_links(&directory)?;
    let path = directory.join(format!("{index}.{format}"));
    let file = tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .await?;
    Ok((path, file))
}

async fn write_response(
    response: reqwest::Response,
    root: &Path,
    job: &str,
    attempt: &str,
    index: u32,
    format: &str,
) -> Result<Artifact> {
    ensure!(
        response
            .content_length()
            .is_none_or(|size| size > 0 && size <= MAX_ARTIFACT as u64),
        "Endpoint artifact size outside cap"
    );
    let (path, mut file) = output_file(root, job, attempt, index, format).await?;
    let mut stream = response.bytes_stream();
    let mut count = 0usize;
    let mut prefix = Vec::new();
    let mut digest = ring::digest::Context::new(&ring::digest::SHA256);
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| anyhow::anyhow!("Endpoint artifact body failed"))?;
        count = count
            .checked_add(chunk.len())
            .context("Artifact size overflow")?;
        ensure!(count <= MAX_ARTIFACT, "Endpoint artifact exceeded byte cap");
        if prefix.len() < 32 {
            prefix.extend_from_slice(&chunk[..chunk.len().min(32 - prefix.len())]);
        }
        digest.update(&chunk);
        file.write_all(&chunk).await?;
    }
    ensure!(
        count > 0 && crate::media::validation::valid_magic(format, &prefix),
        "Endpoint artifact format malformed"
    );
    file.sync_all().await?;
    Ok(Artifact {
        path,
        format: format.into(),
        bytes: count as u64,
        sha256: digest
            .finish()
            .as_ref()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect(),
        index,
    })
}
async fn write_bytes(
    bytes: &[u8],
    root: &Path,
    job: &str,
    attempt: &str,
    index: u32,
    format: &str,
) -> Result<Artifact> {
    ensure!(
        !bytes.is_empty() && bytes.len() <= MAX_ARTIFACT,
        "Endpoint artifact size outside cap"
    );
    let (path, mut file) = output_file(root, job, attempt, index, format).await?;
    file.write_all(bytes).await?;
    file.sync_all().await?;
    Ok(Artifact {
        path,
        format: format.into(),
        bytes: bytes.len() as u64,
        sha256: crate::cluster::signing::sha256(bytes),
        index,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, http::StatusCode, response::IntoResponse, routing::get};

    fn runtime(base: &str, origins: Vec<String>) -> EndpointRuntime {
        let profile = serde_json::from_value(json!({"model_id":"multimodal","version":"v1","workload":"image","upstream_model":"exact","base_url":base,"artifact_origins":origins,"credential_file":"config/fixture.key","capabilities":["image-generation"],"concurrency":1,"resource_class":"endpoint","manifest_sha256":"a".repeat(64)})).unwrap();
        EndpointRuntime {
            profile,
            client: client_builder().build().unwrap(),
        }
    }

    const IMAGE_HEADER_FIXTURES: [(&str, &str, &[u8]); 3] = [
        ("png", "image/png", b"\x89PNG\r\n\x1a\nsynthetic-header"),
        ("jpeg", "image/jpeg", b"\xff\xd8\xffsynthetic-header"),
        ("webp", "image/webp", b"RIFF\0\0\0\0WEBPsynthetic-header"),
    ];

    async fn image_format_case(
        transport: &'static str,
        mime: &'static str,
        bytes: &'static [u8],
        requested: Option<Value>,
    ) -> (Result<Vec<Artifact>>, std::path::PathBuf) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let artifact_url = format!("{origin}/artifact");
        let generations = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let generation_count = generations.clone();
        let app = Router::new()
            .route(
                "/v1/images/generations",
                axum::routing::post(move |axum::Json(input): axum::Json<Value>| {
                    let artifact_url = artifact_url.clone();
                    let generations = generations.clone();
                    async move {
                        generations.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        assert_eq!(input["model"], "exact");
                        match transport {
                            "binary" => ([("content-type", mime)], bytes).into_response(),
                            "inline" => axum::Json(json!({"data":[{"b64_json":
                                base64::engine::general_purpose::STANDARD.encode(bytes)
                            }]}))
                            .into_response(),
                            "url" => {
                                axum::Json(json!({"data":[{"url":artifact_url}]})).into_response()
                            }
                            _ => panic!("Unsupported fixture transport"),
                        }
                    }
                }),
            )
            .route(
                "/artifact",
                get(move || async move { ([("content-type", mime)], bytes) }),
            );
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let endpoint = runtime(&format!("{origin}/v1"), vec![origin]);
        let root = std::env::temp_dir().join(format!(
            "forest-image-format-{}",
            crate::cluster::protocol::identifier()
        ));
        let mut input =
            json!({"model":"cluster/multimodal@v1", "prompt":"Synthetic image format fixture"});
        if let Some(requested) = requested {
            input["output_format"] = requested;
        }
        let (sender, _receiver) = mpsc::channel(8);
        let result = endpoint
            .media("image", input, &root, "job", "attempt", &sender)
            .await;
        task.abort();
        assert_eq!(
            generation_count.load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        (result, root)
    }

    async fn rejects_image_format_mismatches(transport: &'static str) {
        for (actual, mime, bytes) in IMAGE_HEADER_FIXTURES {
            for requested in ["png", "jpeg", "webp"] {
                if requested == actual {
                    continue;
                }
                let (result, root) =
                    image_format_case(transport, mime, bytes, Some(json!(requested))).await;
                let wrote_outputs = root.join("outputs").exists();
                let error = result.err().map(|error| error.to_string());
                let _ = std::fs::remove_dir_all(root);
                assert!(
                    error
                        .as_deref()
                        .is_some_and(|error| error.contains("image format mismatch")),
                    "{transport}: requested {requested}, received {actual}, error {error:?}"
                );
                assert!(!wrote_outputs, "{transport}: mismatched output was written");
            }
        }
    }

    #[tokio::test]
    async fn image_format_contract_binary_rejects_requested_mismatch_before_writing() {
        rejects_image_format_mismatches("binary").await;
    }

    #[tokio::test]
    async fn image_format_contract_inline_rejects_requested_mismatch_before_writing() {
        rejects_image_format_mismatches("inline").await;
    }

    #[tokio::test]
    async fn image_format_contract_url_rejects_requested_mismatch_before_writing() {
        rejects_image_format_mismatches("url").await;
    }

    #[tokio::test]
    async fn image_format_contract_matching_formats_preserve_bytes_for_all_response_paths() {
        for transport in ["binary", "inline", "url"] {
            for (format, mime, bytes) in IMAGE_HEADER_FIXTURES {
                let (result, root) =
                    image_format_case(transport, mime, bytes, Some(json!(format))).await;
                let artifacts = result.unwrap();
                assert_eq!(artifacts.len(), 1);
                assert_eq!(artifacts[0].format, format);
                assert_eq!(artifacts[0].path.extension().unwrap(), format);
                assert_eq!(tokio::fs::read(&artifacts[0].path).await.unwrap(), bytes);
                std::fs::remove_dir_all(root).unwrap();
            }
        }
    }

    #[tokio::test]
    async fn image_format_contract_omitted_or_null_accepts_detected_format_for_all_response_paths()
    {
        for transport in ["binary", "inline", "url"] {
            for (format, mime, bytes) in IMAGE_HEADER_FIXTURES {
                for requested in [None, Some(Value::Null)] {
                    let (result, root) = image_format_case(transport, mime, bytes, requested).await;
                    let artifacts = result.unwrap();
                    assert_eq!(artifacts.len(), 1);
                    assert_eq!(artifacts[0].format, format);
                    assert_eq!(tokio::fs::read(&artifacts[0].path).await.unwrap(), bytes);
                    std::fs::remove_dir_all(root).unwrap();
                }
            }
        }
    }

    #[tokio::test]
    async fn image_format_contract_mime_must_agree_with_magic_for_binary_and_download() {
        for transport in ["binary", "url"] {
            for (format, mime, _) in IMAGE_HEADER_FIXTURES {
                for (actual, _, bytes) in IMAGE_HEADER_FIXTURES {
                    if actual == format {
                        continue;
                    }
                    let (result, root) =
                        image_format_case(transport, mime, bytes, Some(json!(format))).await;
                    let error = result.err().map(|error| error.to_string());
                    let _ = std::fs::remove_dir_all(root);
                    assert!(
                        error
                            .as_deref()
                            .is_some_and(|error| error.contains("format malformed")),
                        "{transport}: MIME {mime}, encoded {actual}, error {error:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn declared_discovery_is_explicit_digest_bound_and_generation_only() {
        let mut endpoint = runtime("http://127.0.0.1:8080/v1", vec![]);
        endpoint.profile.validate().unwrap();
        let listed_digest = endpoint.profile.digest().unwrap();
        let mut declared = serde_json::to_value(&endpoint.profile).unwrap();
        assert!(declared.get("model_discovery").is_none());
        let mut explicit_listed = declared.clone();
        explicit_listed["model_discovery"] = json!("listed");
        assert_eq!(
            serde_json::from_value::<EndpointProfile>(explicit_listed)
                .unwrap()
                .digest()
                .unwrap(),
            listed_digest
        );
        declared["model_discovery"] = json!("declared");
        endpoint.profile = serde_json::from_value(declared.clone()).unwrap();
        endpoint.profile.validate().unwrap();
        assert_ne!(endpoint.profile.digest().unwrap(), listed_digest);
        for (workload, capability) in [
            ("text", "chat"),
            ("embedding", "embedding"),
            ("video", "video-generation"),
        ] {
            endpoint.profile.workload = workload.into();
            endpoint.profile.capabilities = vec![capability.into()];
            assert!(endpoint.profile.validate().is_err());
        }
        declared["model_discovery"] = json!("unrestricted");
        assert!(serde_json::from_value::<EndpointProfile>(declared).is_err());
    }

    #[tokio::test]
    async fn declared_discovery_retains_bounded_valid_model_list_and_strict_default() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new()
            .route(
                "/v1/models",
                get(|| async { axum::Json(json!({"data":[{"id":"other-model"}]})) }),
            )
            .route(
                "/malformed/models",
                get(|| async { axum::Json(json!({"data":[{}]})) }),
            )
            .route("/failed/models", get(|| async { StatusCode::BAD_GATEWAY }));
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut endpoint = runtime(&format!("{origin}/v1"), vec![]);
        assert!(endpoint.probe().await.is_err());
        endpoint.profile.model_discovery = crate::worker::endpoint_config::ModelDiscovery::Declared;
        endpoint.probe().await.unwrap();
        for path in ["malformed", "failed"] {
            endpoint.profile.base_url = format!("{origin}/{path}");
            assert!(endpoint.probe().await.is_err(), "{path}");
        }
        task.abort();
    }

    #[test]
    fn video_failures_and_unknown_statuses_never_publish_partial_output_urls() {
        for status in [
            json!("failed"),
            json!("cancelled"),
            json!("canceled"),
            json!("unknown"),
            json!(null),
            json!(1),
        ] {
            let value = json!({"id":"video_1","status":status,"data":[{"url":"https://approved.example/partial.mp4"}]});
            assert!(video_pending(&value).is_err(), "{value}");
        }
        assert!(video_pending(&json!({"status":"completed","error":{"message":"failed"},"url":"https://approved.example/partial.mp4"})).is_err());
        for status in ["queued", "pending", "processing", "in_progress", "running"] {
            assert!(
                video_pending(
                    &json!({"status":status,"url":"https://approved.example/partial.mp4"})
                )
                .unwrap()
            );
        }
        for status in ["completed", "succeeded"] {
            assert!(
                !video_pending(
                    &json!({"status":status,"url":"https://approved.example/final.mp4"})
                )
                .unwrap()
            );
        }
        assert!(
            !video_pending(&json!({"data":[{"url":"https://approved.example/final.mp4"}]}))
                .unwrap()
        );
    }

    #[test]
    fn artifact_ip_policy_blocks_private_mapped_reserved_metadata_and_nonpublic_ranges() {
        for address in [
            "0.0.0.0",
            "127.0.0.1",
            "10.0.0.1",
            "172.16.0.1",
            "192.168.0.1",
            "169.254.169.254",
            "100.100.100.200",
            "198.18.1.1",
            "192.0.2.1",
            "198.51.100.1",
            "203.0.113.1",
            "224.0.0.1",
            "240.0.0.1",
            "255.255.255.255",
            "::",
            "::1",
            "::ffff:127.0.0.1",
            "fc00::1",
            "fe80::1",
            "2001:db8::1",
        ] {
            assert!(!public_ip(address.parse().unwrap()), "{address}");
        }
        for address in ["1.1.1.1", "8.8.8.8", "2606:4700:4700::1111"] {
            assert!(public_ip(address.parse().unwrap()), "{address}");
        }
        assert!(!public_ip(IpAddr::V4(std::net::Ipv4Addr::new(
            192, 88, 99, 1
        ))));
    }

    #[tokio::test]
    async fn speech_uses_exact_upstream_identity_and_binary_mp3_default() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new().route(
            "/v1/audio/speech",
            axum::routing::post(|axum::Json(input): axum::Json<Value>| async move {
                assert_eq!(
                    input,
                    json!({"model":"google-tts/en", "input":"Hello forest"})
                );
                (
                    [("content-type", "audio/mpeg")],
                    b"ID3local-fixture".as_slice(),
                )
            }),
        );
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut endpoint = runtime(&format!("{origin}/v1"), vec![]);
        endpoint.profile.workload = "audio".into();
        endpoint.profile.capabilities = vec!["audio-speech".into()];
        endpoint.profile.upstream_model = "google-tts/en".into();
        let root = std::env::temp_dir().join(format!(
            "forest-speech-contract-{}",
            crate::cluster::protocol::identifier()
        ));
        let (sender, _receiver) = mpsc::channel(8);
        let artifacts = endpoint
            .media(
                "audio",
                json!({"model":"cluster/trial-upstream-audio@1", "input":"Hello forest"}),
                &root,
                "job",
                "attempt",
                &sender,
            )
            .await
            .unwrap();
        assert_eq!(artifacts.len(), 1);
        assert_eq!(artifacts[0].format, "mp3");
        assert_eq!(
            tokio::fs::read(&artifacts[0].path).await.unwrap(),
            b"ID3local-fixture"
        );
        task.abort();
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn approved_artifacts_reject_redirect_private_origin_oversized_body_and_bad_magic() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new()
            .route(
                "/redirect",
                get(|| async { (StatusCode::FOUND, [("location", "/ok")]).into_response() }),
            )
            .route(
                "/oversized",
                get(|| async {
                    (
                        [
                            ("content-type", "image/png"),
                            ("content-length", "67108865"),
                        ],
                        axum::body::Body::empty(),
                    )
                        .into_response()
                }),
            )
            .route(
                "/bad",
                get(|| async {
                    ([("content-type", "image/png")], "invalid signature").into_response()
                }),
            );
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let endpoint = runtime(
            &format!("{origin}/v1"),
            vec![
                origin.clone(),
                "https://127.0.0.1".into(),
                "https://169.254.169.254".into(),
            ],
        );
        for url in [
            format!("{origin}/redirect"),
            "https://127.0.0.1/path".into(),
            "https://169.254.169.254/latest/meta-data".into(),
            "https://unapproved.example/path".into(),
            format!("{}@{}/bad", origin, listener_host(&origin)),
        ] {
            assert!(endpoint.artifact_response(&url).await.is_err(), "{url}");
        }
        let root = std::env::temp_dir().join(format!(
            "forest-artifact-negative-{}",
            crate::cluster::protocol::identifier()
        ));
        for path in ["oversized", "bad"] {
            let response = endpoint
                .artifact_response(&format!("{origin}/{path}"))
                .await;
            if let Ok(response) = response {
                assert!(
                    write_response(response, &root, "job", path, 0, "png")
                        .await
                        .is_err(),
                    "{path}"
                );
            }
        }
        task.abort();
        let _ = std::fs::remove_dir_all(root);
    }
    fn listener_host(origin: &str) -> &str {
        origin.strip_prefix("http://").unwrap()
    }
}
