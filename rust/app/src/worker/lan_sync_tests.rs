use super::*;
use crate::cluster::{packages::{PackageFile, Recipe, Transfer, LanPeer}, protocol, signing::{self, Action, Operation, SigningService}};
use base64::{Engine, engine::general_purpose::STANDARD};
use ring::signature::{Ed25519KeyPair, KeyPair};

fn fixture() -> (Arc<WorkerConfig>, SigningService, Ed25519KeyPair, Operation) {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let mut config = WorkerConfig::new("PC01", "wss://master.test/ws/v1/workers", std::env::temp_dir().join(format!("forest-lan-{}", protocol::identifier()))).unwrap();
    config.create_layout().unwrap();
    config.lan_sync = Some(super::super::config::LanSyncConfig {bind_addr:"10.0.0.2:20130".parse().unwrap(), advertised_addr:"10.0.0.2:20130".parse().unwrap(), certificate_path:"config/lan.der".into(), private_key_path:"config/lan-key.der".into()});
    let certificate = ensure_identity(&config).unwrap().unwrap();
    let document = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    let key = Ed25519KeyPair::from_pkcs8(document.as_ref()).unwrap();
    std::fs::write(config.root.join("config/deployment-public.pem"), STANDARD.encode(key.public_key().as_ref())).unwrap();
    let signer = SigningService::new(Some(&STANDARD.encode(document.as_ref())), None, vec!["https://repository.test/".into()]).unwrap();
    let recipe = Recipe {name:"granite".into(), source:"custom-https".into(), revision:"1".into(), files:vec![PackageFile {path:"weights.bin".into(), bytes:5, sha256:signing::sha256(b"model"), url:"https://repository.test/weights.bin".into()}]};
    let fetched = Transfer {recipe:recipe.clone(), storage_root:"models".into(), path:"source-location".into(), source:None, destination_ip:None, source_storage_root:None, source_path:None};
    let placement = super::super::package_store::prepare(&config, &fetched, "fetch-source").unwrap();
    std::fs::write(placement.staging.join("weights.bin"), b"model").unwrap();
    let mut journal = super::super::journal::Journal::open(&config.root.join("state/operations.sqlite")).unwrap();
    super::super::package_store::finish(&config, &fetched, placement, 5, &mut journal).unwrap();
    let now = chrono::Utc::now().timestamp();
    let operation = Operation {operation_id:protocol::identifier(), nonce:protocol::identifier(), target_worker_id:"PC02".into(), action:Action::SyncPackage, issued_at:now, expires_at:now+600, model_id:None, version:None, manifest_sha256:String::new(), manifest:None, command:None, sources:Default::default(), transfer:Some(Transfer {recipe, storage_root:"models".into(), path:"different-destination".into(), source:Some(LanPeer {worker_id:"PC01".into(), address:"10.0.0.2:20130".parse().unwrap(), certificate_b64:STANDARD.encode(certificate)}), destination_ip:Some("10.0.0.3".parse().unwrap()), source_storage_root:Some("models".into()), source_path:Some("source-location".into())})};
    (Arc::new(config), signer, key, operation)
}

fn request(signed: &SignedOperation, path: &str) -> Request<Body> {
    Request::builder().method("POST").uri("/v1/model-sync").body(Body::from(json!({"signed":signed,"file_path":path}).to_string())).unwrap()
}

#[tokio::test]
async fn source_serves_verified_bytes_only_to_the_signed_destination_and_location() {
    let (config, signer, _, operation) = fixture();
    let signed = signer.sign(operation).unwrap();
    let destination = "10.0.0.3:3456".parse().unwrap();
    let response = handle_inner(config.clone(), destination, request(&signed, "weights.bin")).await.unwrap();
    assert_eq!(response.headers()["x-forest-source"], "PC01");
    assert_eq!(axum::body::to_bytes(response.into_body(), 100).await.unwrap().as_ref(), b"model");
    for peer in ["10.0.0.2:3456", "10.0.0.4:3456", "8.8.8.8:3456"] {
        assert!(handle_inner(config.clone(), peer.parse().unwrap(), request(&signed,"weights.bin")).await.is_err());
    }
    assert!(handle_inner(config.clone(), destination, request(&signed,"../config/worker.token")).await.is_err());
    assert!(handle_inner(config.clone(), destination, request(&signed,"other.bin")).await.is_err());
    super::super::lifecycle_fs::remove_tree(&config.root).unwrap();
}

#[tokio::test]
async fn source_refuses_forgery_expiry_certificate_location_and_corrupt_bytes() {
    let (config, signer, key, operation) = fixture();
    let peer = "10.0.0.3:3456".parse().unwrap();
    let signed = signer.sign(operation.clone()).unwrap();
    let mut forged = signed.clone(); forged.operation.transfer.as_mut().unwrap().path = "altered".into();
    assert!(handle_inner(config.clone(), peer, request(&forged,"weights.bin")).await.is_err());
    for mutation in ["expiry", "certificate", "location", "source"] {
        let mut invalid = operation.clone();
        match mutation {
            "expiry" => {invalid.issued_at-=1000;invalid.expires_at=chrono::Utc::now().timestamp()-1;},
            "certificate" => invalid.transfer.as_mut().unwrap().source.as_mut().unwrap().certificate_b64=STANDARD.encode(vec![0;256]),
            "location" => invalid.transfer.as_mut().unwrap().source_path=Some("not-stored".into()),
            _ => invalid.transfer.as_mut().unwrap().source.as_mut().unwrap().worker_id="PC03".into(),
        }
        let invalid = SignedOperation {signature_b64:STANDARD.encode(key.sign(&signing::canonical(&invalid).unwrap()).as_ref()), operation:invalid};
        assert!(handle_inner(config.clone(), peer, request(&invalid,"weights.bin")).await.is_err(), "{mutation}");
    }
    let path = config.root.join("models/source-location/weights.bin");
    #[cfg(windows)]
    { let mut permissions = std::fs::metadata(&path).unwrap().permissions(); permissions.set_readonly(false); std::fs::set_permissions(&path, permissions).unwrap(); }
    std::fs::remove_file(&path).unwrap();
    std::fs::write(path,b"wrong").unwrap();
    assert!(handle_inner(config.clone(),peer,request(&signed,"weights.bin")).await.is_err());
    super::super::lifecycle_fs::remove_tree(&config.root).unwrap();
}

#[tokio::test]
async fn transfer_transport_requires_the_pinned_tls_identity_and_refuses_redirects() {
    let (config, _, _, _) = fixture();
    let acceptor = tls_acceptor(&config).unwrap().unwrap();
    let certificate = ensure_identity(&config).unwrap().unwrap();
    let other = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                let Ok(tls) = acceptor.accept(socket).await else { return };
                let service = service_fn(|request: Request<Incoming>| async move {
                    let response = if request.uri().path() == "/redirect" {
                        Response::builder().status(StatusCode::FOUND).header("location", "https://unapproved.example/").body(Body::empty()).unwrap()
                    } else {
                        Response::new(Body::from("verified bytes"))
                    };
                    Ok::<_, Infallible>(response)
                });
                let _ = hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(tls), service).await;
            });
        }
    });
    let url = format!("https://localhost:{}", address.port());
    let client = transfer_client(&certificate).unwrap();
    let response = client.get(&url).send().await.unwrap();
    assert_eq!(response.text().await.unwrap(), "verified bytes");
    let wrong_identity = transfer_client(other.cert.der()).unwrap().get(&url).send().await.unwrap_err();
    assert!(wrong_identity.is_connect());
    let response = client.get(format!("{url}/redirect")).send().await.unwrap();
    assert_eq!(response.status(), StatusCode::FOUND);
    server.abort();
    let _ = server.await;
    super::super::lifecycle_fs::remove_tree(&config.root).unwrap();
}
