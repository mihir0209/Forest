use super::*;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct Repository {
    client: reqwest::Client,
    base: String,
    requests: Arc<Mutex<Vec<String>>>,
    count: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl Repository {
    async fn new(mode: &str, body: &[u8]) -> Self {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["repo.test".into()]).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let tls = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.der().clone()],
                rustls_pki_types::PrivatePkcs8KeyDer::from(signing_key.serialize_der()).into(),
            )
            .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls));
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(1))
            .read_timeout(Duration::from_secs(2))
            .add_root_certificate(reqwest::Certificate::from_der(cert.der()).unwrap())
            .resolve("repo.test", address)
            .build()
            .unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let count = Arc::new(AtomicUsize::new(0));
        let records = requests.clone();
        let received = count.clone();
        let body = body.to_vec();
        let mode = mode.to_owned();
        let task = tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let acceptor = acceptor.clone();
                let records = records.clone();
                let received = received.clone();
                let body = body.clone();
                let mode = mode.clone();
                tokio::spawn(async move {
                    let Ok(mut socket) = acceptor.accept(socket).await else {
                        return;
                    };
                    let mut request = Vec::new();
                    let mut buffer = [0u8; 1024];
                    while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                        let count = socket.read(&mut buffer).await.unwrap();
                        if count == 0 {
                            return;
                        }
                        request.extend_from_slice(&buffer[..count]);
                        assert!(request.len() < 16384);
                    }
                    received.fetch_add(1, Ordering::SeqCst);
                    let text = String::from_utf8(request).unwrap();
                    let range = text.lines().find_map(|line| {
                        line.to_ascii_lowercase()
                            .strip_prefix("range: ")
                            .map(str::to_owned)
                    });
                    records
                        .lock()
                        .unwrap()
                        .push(range.clone().unwrap_or_default());
                    if mode == "redirect" {
                        socket.write_all(b"HTTP/1.1 302 Found\r\nLocation: https://evil.test/stolen\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
                        return;
                    }
                    let body = if mode == "hash" {
                        vec![b'x'; body.len()]
                    } else {
                        body
                    };
                    let (status, extra, mut data) = if let Some(range) = range {
                        let tail = range.strip_prefix("bytes=").unwrap();
                        let (start, end) = tail.split_once('-').unwrap();
                        let start = start.parse::<usize>().unwrap();
                        let end = if end.is_empty() {
                            body.len() - 1
                        } else {
                            end.parse::<usize>().unwrap()
                        };
                        (
                            "206 Partial Content",
                            format!("Content-Range: bytes {start}-{end}/{}\r\n", body.len()),
                            body[start..=end].to_vec(),
                        )
                    } else {
                        ("200 OK", String::new(), body)
                    };
                    let length = if mode == "length" {
                        data.len() + 5
                    } else {
                        data.len()
                    };
                    if mode == "truncated" {
                        data.truncate(data.len() / 2);
                    }
                    let response = format!(
                        "HTTP/1.1 {status}\r\n{extra}Content-Length: {length}\r\nConnection: close\r\n\r\n"
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                    let _ = socket.write_all(&data).await;
                    let _ = socket.shutdown().await;
                });
            }
        });
        Self {
            client,
            base: format!("https://repo.test:{}/objects/", address.port()),
            requests,
            count,
            task,
        }
    }
}

impl Drop for Repository {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn worker() -> WorkerConfig {
    let root = std::env::temp_dir().join(format!(
        "forest-download-{}",
        crate::cluster::protocol::identifier()
    ));
    let config = WorkerConfig::new("PC01", "wss://master.test/ws/v1/workers", root).unwrap();
    config.create_layout().unwrap();
    config
}

#[tokio::test]
async fn tls_range_resume_revalidates_prefix_and_repairs_corrupted_partial_bytes() {
    let body = b"GGUF trusted weight bytes for resumable transport";
    let repository = Repository::new("good", body).await;
    let mut config = worker();
    config.lifecycle.repository_bases = vec![repository.base.clone()];
    let mut journal = Journal::open(&config.root.join("state/operations.sqlite")).unwrap();
    journal.begin("op", "nonce", "digest").unwrap();
    let file = ModelFile {
        path: "weights.gguf".into(),
        bytes: body.len() as u64,
        sha256: signing::sha256(body),
        source_id: "source".into(),
    };
    let grant = SourceGrant {
        url: format!(
            "{}weights?X-Amz-Signature=CAPABILITY_NOT_FOR_LOGS",
            repository.base
        ),
        expires_at: chrono::Utc::now().timestamp() + 600,
    };
    let path = config.root.join("staging/partial.gguf");
    std::fs::write(&path, &body[..8]).unwrap();
    journal.checkpoint("op", &file.path, 8, None).unwrap();
    let downloader = Downloader {
        client: repository.client.clone(),
    };
    downloader
        .download(&config, &mut journal, "op", &file, &grant, &path)
        .await
        .unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), body);
    assert_eq!(
        *repository.requests.lock().unwrap(),
        vec!["bytes=0-7", "bytes=8-"]
    );
    repository.requests.lock().unwrap().clear();
    std::fs::write(&path, b"CORRUPT!").unwrap();
    journal.checkpoint("op", &file.path, 8, None).unwrap();
    downloader
        .download(&config, &mut journal, "op", &file, &grant, &path)
        .await
        .unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), body);
    assert_eq!(*repository.requests.lock().unwrap(), vec!["bytes=0-7", ""]);
    std::fs::remove_dir_all(config.root).unwrap();
}

#[tokio::test]
async fn signed_install_downloads_verifies_atomically_installs_and_refreshes_inventory() {
    use crate::cluster::signing::{Action, Manifest, SignedManifest, SigningService};
    use base64::Engine;
    use ring::signature::{Ed25519KeyPair, KeyPair};
    use std::{
        collections::BTreeMap,
        sync::{Arc, atomic::AtomicBool},
    };

    let body = b"GGUF signed lifecycle install fixture";
    let repository = Repository::new("good", body).await;
    let mut config = worker();
    config.lifecycle.repository_bases = vec![repository.base.clone()];
    let document = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    let key = Ed25519KeyPair::from_pkcs8(document.as_ref()).unwrap();
    let encoded_private = base64::engine::general_purpose::STANDARD.encode(document.as_ref());
    let service =
        SigningService::new(Some(&encoded_private), None, vec![repository.base.clone()]).unwrap();
    std::fs::write(
        config.root.join("config/deployment-public.pem"),
        base64::engine::general_purpose::STANDARD.encode(key.public_key().as_ref()),
    )
    .unwrap();
    let manifest = Manifest {
        model_id: "pine".into(),
        version: "v1".into(),
        workload: "text".into(),
        runtime: "llama.cpp".into(),
        runtime_version: "fixture-1".into(),
        min_vram_mb: 256,
        min_disk_bytes: body.len() as u64,
        execution_vram_mb: Some(serde_json::json!(64)),
        endpoint_profile: None,
        files: vec![ModelFile {
            path: "weights.gguf".into(),
            bytes: body.len() as u64,
            sha256: signing::sha256(body),
            source_id: "model-artifact".into(),
        }],
    };
    let signed_manifest = SignedManifest {
        signature_b64: base64::engine::general_purpose::STANDARD
            .encode(key.sign(&signing::canonical(&manifest).unwrap()).as_ref()),
        manifest,
    };
    let now = chrono::Utc::now().timestamp();
    let mut sources = BTreeMap::new();
    sources.insert(
        "model-artifact".into(),
        SourceGrant {
            url: format!(
                "{}weights.gguf?X-Amz-Signature=TEST_CAPABILITY",
                repository.base
            ),
            expires_at: now + 600,
        },
    );
    let operation = crate::cluster::signing::Operation {
        operation_id: crate::cluster::protocol::identifier(),
        target_worker_id: "PC01".into(),
        action: Action::InstallModel,
        manifest_sha256: signed_manifest.manifest.digest().unwrap(),
        issued_at: now,
        expires_at: now + 600,
        nonce: crate::cluster::protocol::identifier(),
        model_id: Some("pine".into()),
        version: Some("v1".into()),
        manifest: Some(signed_manifest),
        sources,
        command: None,
        transfer: None,
    };
    let signed = service.sign(operation).unwrap();
    let mut journal = Journal::open(&config.root.join("state/operations.sqlite")).unwrap();
    assert_eq!(
        super::super::operations::accept(&config, &mut journal, &signed).unwrap(),
        super::super::journal::BeginOutcome::New
    );
    journal
        .transition(
            &signed.operation.operation_id,
            super::super::journal::OperationState::Running,
            None,
        )
        .unwrap();
    let mut runtime =
        super::super::runtime::Runtime::new(config.clone(), Arc::new(AtomicBool::new(false)))
            .await
            .unwrap();
    let downloader = Downloader {
        client: repository.client.clone(),
    };
    let (output, mut events) = tokio::sync::mpsc::channel(16);
    let result = super::super::operations::execute(
        &config,
        &mut runtime,
        &signed,
        &mut journal,
        &output,
        Some(&downloader),
    )
    .await
    .unwrap();
    assert_eq!(result["installed"], true);
    assert_eq!(
        std::fs::read(config.root.join("models/pine/v1/weights.gguf")).unwrap(),
        body
    );
    assert!(
        std::fs::metadata(config.root.join("models/pine/v1/weights.gguf"))
            .unwrap()
            .permissions()
            .readonly()
    );
    assert!(
        !config
            .root
            .join(format!("staging/{}", signed.operation.operation_id))
            .exists()
    );
    assert!(
        super::super::operations::managed(&config, true)
            .unwrap()
            .iter()
            .any(|(installed, active)| installed.manifest.model_id == "pine"
                && installed.manifest.version == "v1"
                && !active)
    );
    assert!(
        runtime
            .inventory()
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["model_id"] == "pine"
                && entry["version"] == "v1"
                && entry["verified"] == true
                && entry["active"] == false)
    );
    assert!(
        super::super::operations::active_models(&config)
            .unwrap()
            .current
            .is_none()
    );
    assert!(!repository.requests.lock().unwrap().is_empty());
    while let Ok(event) = events.try_recv() {
        assert!(!event.to_string().contains("TEST_CAPABILITY"));
    }
    runtime.stop().await;
    std::fs::remove_dir_all(config.root).unwrap();
}

#[tokio::test]
async fn failed_signed_urls_are_redacted_and_redirect_hash_length_storage_faults_fail_closed() {
    for mode in ["redirect", "hash", "length", "truncated"] {
        let body = b"GGUF approved weight fixture";
        let repository = Repository::new(mode, body).await;
        let mut config = worker();
        config.lifecycle.repository_bases = vec![repository.base.clone()];
        let mut journal = Journal::open(&config.root.join("state/operations.sqlite")).unwrap();
        journal.begin("op", "nonce", "digest").unwrap();
        let file = ModelFile {
            path: "weights.gguf".into(),
            bytes: body.len() as u64,
            sha256: signing::sha256(body),
            source_id: "source".into(),
        };
        let grant = SourceGrant {
            url: format!(
                "{}weights?X-Amz-Signature=VERY_SECRET_CAPABILITY",
                repository.base
            ),
            expires_at: chrono::Utc::now().timestamp() + 600,
        };
        let path = config.root.join("staging/partial.gguf");
        let error = Downloader {
            client: repository.client.clone(),
        }
        .download(&config, &mut journal, "op", &file, &grant, &path)
        .await
        .unwrap_err();
        assert!(!format!("{error:#?}").contains("VERY_SECRET_CAPABILITY"));
        assert!(!format!("{error:#?}").contains("X-Amz"));
        assert!(
            repository.count.load(Ordering::SeqCst) <= 5,
            "bounded attempts and prefix rechecks"
        );
        assert!(!config.root.join("models/tree/v1").exists());
        config.lifecycle.max_storage_bytes = 1;
        assert!(storage_check(&config, body.len() as u64).is_err());
        std::fs::remove_dir_all(config.root).unwrap();
    }
    let config = worker();
    let path = config.root.join("staging/disk-fault.gguf");
    std::fs::create_dir(&path).unwrap();
    assert!(truncate(&path).is_err());
    std::fs::remove_dir_all(config.root).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn symlink_components_and_regular_file_storage_failures_are_rejected_before_network() {
    use std::os::unix::fs::symlink;
    let config = worker();
    let outside = config.root.join("outside");
    std::fs::create_dir(&outside).unwrap();
    let link = config.root.join("staging/link");
    symlink(&outside, &link).unwrap();
    assert!(super::super::config::reject_links(&link.join("weights.gguf")).is_err());
    assert!(lifecycle_fs::atomic(&link.join("pointer.json"), b"{}").is_err());
    assert!(!outside.join("pointer.json").exists());
    assert!(lifecycle_fs::usage(&config.root.join("staging")).is_err());
    std::fs::remove_dir_all(config.root).unwrap();
}
