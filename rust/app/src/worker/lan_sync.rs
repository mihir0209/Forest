//! Authenticated worker-to-worker model transfer.
//!
//! The master signs the destination operation.  The destination presents that
//! envelope to the source over a pinned, worker-local TLS connection.  The
//! source accepts only its own package receipt and the exact file named by the
//! signed recipe; the master never relays model bytes.

use super::{config::{WorkerConfig, reject_links}, downloads::file_hash};
use crate::cluster::{packages, signing::SignedOperation};
use anyhow::{Context, Result, ensure};
use axum::body::Body;
use futures_util::StreamExt;
use hyper::{Request, Response, StatusCode, body::Incoming, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use serde_json::{Value, json};
use std::{convert::Infallible, net::SocketAddr, sync::Arc, time::Duration};
use tokio::{io::AsyncWriteExt, net::TcpListener, task::JoinHandle};
use tokio_rustls::{TlsAcceptor, rustls::ServerConfig, rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer}};

const MAX_REQUEST: usize = 262_144;

pub fn ensure_identity(config: &WorkerConfig) -> Result<Option<Vec<u8>>> {
    let Some(lan) = &config.lan_sync else { return Ok(None) };
    let cert = config.root.join(&lan.certificate_path);
    let key = config.root.join(&lan.private_key_path);
    reject_links(&cert)?; reject_links(&key)?;
    if !cert.exists() || !key.exists() {
        let ip = lan.advertised_addr.ip().to_string();
        let certified = rcgen::generate_simple_self_signed(vec![ip, "localhost".into()])?;
        std::fs::create_dir_all(cert.parent().context("certificate parent")?)?;
        std::fs::write(&cert, certified.cert.der().as_ref())?;
        std::fs::write(&key, certified.signing_key.serialize_der())?;
        super::secrets::restrict_access(&cert)?; super::secrets::restrict_access(&key)?;
    }
    let bytes = std::fs::read(cert)?;
    ensure!((128..=8192).contains(&bytes.len()), "Invalid LAN certificate");
    Ok(Some(bytes))
}

fn tls_acceptor(config: &WorkerConfig) -> Result<Option<TlsAcceptor>> {
    let Some(lan) = &config.lan_sync else { return Ok(None) };
    let cert = std::fs::read(config.root.join(&lan.certificate_path))?;
    let key = std::fs::read(config.root.join(&lan.private_key_path))?;
    let certs = vec![CertificateDer::from(cert)];
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key));
    let server = ServerConfig::builder().with_no_client_auth().with_single_cert(certs, key)?;
    Ok(Some(TlsAcceptor::from(Arc::new(server))))
}

pub async fn spawn(config: WorkerConfig) -> Result<Option<JoinHandle<()>>> {
    let Some(lan) = &config.lan_sync else { return Ok(None) };
    ensure_identity(&config)?;
    let listener = TcpListener::bind(lan.bind_addr).await?;
    let acceptor = tls_acceptor(&config)?.context("LAN TLS identity unavailable")?;
    let config = Arc::new(config);
    let slots = Arc::new(tokio::sync::Semaphore::new(8));
    Ok(Some(tokio::spawn(async move {
        loop {
            let Ok((stream, peer)) = listener.accept().await else { break };
            let Ok(slot) = slots.clone().try_acquire_owned() else { continue };
            let acceptor = acceptor.clone(); let config = config.clone();
            tokio::spawn(async move {
                let _slot = slot;
                let Ok(Ok(tls)) = tokio::time::timeout(Duration::from_secs(10), acceptor.accept(stream)).await else { return };
                let io = TokioIo::new(tls);
                let service = service_fn(move |request: Request<Incoming>| handle(config.clone(), peer, request.map(Body::new)));
                let _ = hyper::server::conn::http1::Builder::new()
                    .timer(TokioTimer::new()).header_read_timeout(Duration::from_secs(10)).serve_connection(io, service).await;
            });
        }
    })))
}

async fn handle(config: Arc<WorkerConfig>, peer: SocketAddr, request: Request<Body>) -> Result<Response<Body>, Infallible> {
    let result = handle_inner(config, peer, request).await;
    let response = match result {
        Ok(response) => response,
        Err(error) => Response::builder().status(StatusCode::BAD_REQUEST).body(Body::from(json!({"error": error.to_string()}).to_string())).unwrap(),
    };
    Ok(response)
}

async fn handle_inner(config: Arc<WorkerConfig>, peer: SocketAddr, request: Request<Body>) -> Result<Response<Body>> {
    ensure!(request.method() == hyper::Method::POST && request.uri().path() == "/v1/model-sync", "Unknown LAN sync endpoint");
    ensure!(packages::private_ip(peer.ip()), "LAN peer is not private");
    let body = tokio::time::timeout(Duration::from_secs(10), axum::body::to_bytes(request.into_body(), MAX_REQUEST)).await??;
    let envelope: Value = serde_json::from_slice(&body)?;
    let signed: SignedOperation = serde_json::from_value(envelope["signed"].clone())?;
    let transfer = signed.operation.transfer.as_ref().context("Missing transfer")?;
    ensure!(signed.operation.action == crate::cluster::signing::Action::SyncPackage, "Not a sync operation");
    signed.verify(&super::operations::public_key(&config)?, &signed.operation.target_worker_id, chrono::Utc::now().timestamp())?;
    let source = transfer.source.as_ref().context("Missing source peer")?;
    validate_binding(&config, transfer, peer.ip())?;
    let local_cert = ensure_identity(&config)?.context("LAN identity is unavailable")?;
    ensure!(base64::Engine::decode(&base64::engine::general_purpose::STANDARD, &source.certificate_b64)? == local_cert, "Signed source certificate differs from local identity");
    let file_path = envelope["file_path"].as_str().context("Missing package file")?;
    let file = transfer.recipe.files.iter().find(|file| file.path == file_path).context("File is not in signed recipe")?;
    let receipt_path = config.root.join("state/model-locations.json");
    let receipts: Vec<Value> = serde_json::from_slice(&super::lifecycle_fs::read(&receipt_path, 2_000_000)?)?;
    let source_root = transfer.source_storage_root.as_deref().context("Missing source root")?;
    let source_relative = transfer.source_path.as_deref().context("Missing source path")?;
    let _receipt = receipts.iter().find(|receipt| receipt["package_sha256"] == transfer.recipe.digest().unwrap_or_default() && receipt["storage_root"] == source_root && receipt["path"] == source_relative).context("Source package is not stored")?;
    let root = config.lifecycle.storage_roots.get(source_root).context("Unknown source storage root")?;
    let source_path = config.root.join(root).join(source_relative).join(file_path);
    reject_links(&source_path)?;
    let checked = source_path.clone();
    let digest = tokio::task::spawn_blocking(move || file_hash(&checked)).await??;
    ensure!(source_path.is_file() && std::fs::metadata(&source_path)?.len() == file.bytes && digest == file.sha256, "Source package bytes failed verification");
    let file_handle = tokio::fs::File::open(source_path).await?;
    let expiry = signed.operation.expires_at;
    let stream = tokio_util::io::ReaderStream::new(file_handle)
        .take_while(move |_| std::future::ready(chrono::Utc::now().timestamp() < expiry));
    Ok(Response::builder().status(StatusCode::OK).header("content-length", file.bytes).header("x-forest-package", transfer.recipe.digest()?).header("x-forest-source", config.worker_id.clone()).body(Body::from_stream(stream))?)
}

fn validate_binding(config: &WorkerConfig, transfer: &packages::Transfer, peer: std::net::IpAddr) -> Result<()> {
    let source = transfer.source.as_ref().context("Missing source")?;
    let local = config.lan_sync.as_ref().context("LAN sync is disabled")?;
    ensure!(source.worker_id == config.worker_id && source.address == local.advertised_addr, "Source worker or address mismatch");
    ensure!(transfer.destination_ip == Some(peer), "LAN destination IP binding mismatch");
    Ok(())
}

fn transfer_client(certificate: &[u8]) -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .tls_built_in_root_certs(false)
        .connect_timeout(Duration::from_secs(10))
        .read_timeout(Duration::from_secs(30))
        .add_root_certificate(reqwest::Certificate::from_der(certificate)?)
        .build()?)
}

pub async fn sync_from_source(config: &WorkerConfig, signed: &SignedOperation, output: &tokio::sync::mpsc::Sender<Value>, journal: &mut super::journal::Journal) -> Result<Value> {
    let transfer = signed.operation.transfer.as_ref().context("Missing transfer")?;
    let source = transfer.source.as_ref().context("Missing source peer")?;
    let cert = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, &source.certificate_b64)?;
    let local = config.lan_sync.as_ref().context("LAN sync is disabled")?;
    ensure!(transfer.destination_ip == Some(local.advertised_addr.ip()), "Signed destination address mismatch");
    let client = transfer_client(&cert)?;
    let placement = super::package_store::prepare(config, transfer, &signed.operation.operation_id)?;
    let mut total = 0u64;
    for file in transfer.recipe.files.iter().filter(|_| !placement.existing) {
        ensure!(chrono::Utc::now().timestamp() < signed.operation.expires_at, "LAN transfer grant expired");
        let request = client.post(format!("https://{}/v1/model-sync", source.address)).json(&json!({"signed":signed,"file_path":file.path}));
        let response = request.send().await?.error_for_status()?;
        ensure!(response.headers().get("x-forest-source").and_then(|value| value.to_str().ok()) == Some(source.worker_id.as_str()), "Unexpected source worker");
        ensure!(response.content_length() == Some(file.bytes), "Source byte length mismatch");
        ensure!(response.headers().get("x-forest-package").and_then(|value| value.to_str().ok()) == Some(transfer.recipe.digest()?.as_str()), "Source package identity mismatch");
        let path = placement.staging.join(&file.path); reject_links(&path)?; if let Some(parent) = path.parent() { std::fs::create_dir_all(parent)?; } reject_links(&path)?;
        let mut file_out = tokio::fs::File::create(&path).await?;
        let mut stream = response.bytes_stream();
        let mut received = 0u64;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            received = received.checked_add(chunk.len() as u64).context("LAN byte count overflow")?;
            ensure!(received <= file.bytes && chrono::Utc::now().timestamp() < signed.operation.expires_at, "LAN transfer exceeds signed bounds");
            ensure!(super::telemetry::disk_free_bytes(&placement.staging)? > chunk.len() as u64 + 1024*1024, "Insufficient LAN transfer disk space");
            file_out.write_all(&chunk).await?; total += chunk.len() as u64;
        }
        file_out.sync_all().await?;
        ensure!(std::fs::metadata(&path)?.len() == file.bytes && file_hash(&path)? == file.sha256, "Destination hash mismatch");
        let event = journal.operation_event(&signed.operation.operation_id, "OP_PROGRESS", json!({"stage":"downloading","bytes_downloaded":total,"total_bytes":transfer.recipe.bytes()}), None)?;
        output.send(event).await.context("Operation output closed")?;
        journal.checkpoint(&signed.operation.operation_id, &file.path, file.bytes, None)?;
    }
    let receipt = super::package_store::finish(config, transfer, placement, total, journal)?;
    Ok(json!({"synced":true,"receipt":receipt}))
}

#[cfg(test)]
#[path = "lan_sync_tests.rs"]
mod tests;
