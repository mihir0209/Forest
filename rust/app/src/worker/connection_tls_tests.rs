use super::*;
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair, date_time_ymd};
use rustls::pki_types::PrivatePkcs8KeyDer;

async fn check_transport(case: &str, credential: &[u8]) {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let mut ca_params = CertificateParams::new(vec!["Forest fixture CA".into()]).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca_key = KeyPair::generate().unwrap();
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca_params, ca_key);
    let mut leaf = CertificateParams::new(vec![if case == "hostname" {
        "wrong.test".into()
    } else {
        "127.0.0.1".into()
    }])
    .unwrap();
    if case == "expired" {
        leaf.not_before = date_time_ymd(2000, 1, 1);
        leaf.not_after = date_time_ymd(2001, 1, 1);
    }
    let key = KeyPair::generate().unwrap();
    let cert = leaf.signed_by(&key, &issuer).unwrap();
    let server_config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.der().clone(), ca.der().clone()],
            PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        )
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server_config));
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let socket = match acceptor.accept(socket).await {
            Ok(socket) => socket,
            Err(error) => return (false, Vec::new(), Some(error.to_string())),
        };
        let mut socket = tokio_tungstenite::accept_async(socket).await.unwrap();
        let frame = tokio::time::timeout(Duration::from_secs(2), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        (true, frame.into_data().to_vec(), None)
    });
    let transport = if case == "untrusted" {
        ControlTransport::default()
    } else {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(ca.der().clone()).unwrap();
        let client = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        ControlTransport {
            connector: Some(tokio_tungstenite::Connector::Rustls(Arc::new(client))),
        }
    };
    let root = std::env::temp_dir().join(format!("forest-tls-{}", protocol::identifier()));
    let url = format!("wss://127.0.0.1:{}/ws/v1/workers", address.port());
    let config = WorkerConfig::new("PC01", &url, root.clone()).unwrap();
    config.create_layout().unwrap();
    secrets::store_token(&root.join("config/worker.token"), credential).unwrap();
    let healthy = Arc::new(AtomicBool::new(false));
    let mut runtime = Some(Runtime::new(config.clone(), healthy.clone()).await.unwrap());
    let mut journal = Journal::open(&root.join("state/operations.sqlite")).unwrap();
    let (_sender, telemetry) = watch::channel(Telemetry::default());
    let started = Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        session(
            &config,
            &url,
            &mut runtime,
            &mut journal,
            &telemetry,
            &healthy,
            &CancellationToken::new(),
            None,
            &transport,
        ),
    )
    .await
    .unwrap();
    let (upgraded, application_bytes, server_error) =
        tokio::time::timeout(Duration::from_secs(3), server)
            .await
            .unwrap()
            .unwrap();
    let error = format!("{:#}", result.unwrap_err());
    assert!(!error.contains(std::str::from_utf8(credential).unwrap()));
    if case == "trusted" {
        assert!(upgraded);
        let auth: Value = serde_json::from_slice(&application_bytes).unwrap();
        assert_eq!(auth["type"], "AUTH");
        assert_eq!(auth["token"], std::str::from_utf8(credential).unwrap());
    } else {
        assert!(
            !upgraded,
            "{case}: unexpected successful TLS/WebSocket handshake"
        );
        assert!(
            application_bytes.is_empty(),
            "{case}: credentials must never reach application transport"
        );
        assert!(server_error.is_some(), "server must observe TLS failure");
        let expected = match case {
            "untrusted" => "UnknownIssuer",
            "hostname" => "certificate not valid for name",
            "expired" => "certificate expired",
            _ => unreachable!(),
        };
        assert!(
            error.contains(expected),
            "{case}: expected {expected}, got {error}"
        );
    }
    println!(
        "TLS_ACCEPTANCE case={case} upgraded={upgraded} application_bytes={} elapsed_ms={}",
        application_bytes.len(),
        started.elapsed().as_millis()
    );
    drop(runtime);
    drop(journal);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn native_wss_rejects_untrusted_ca_before_auth() {
    check_transport("untrusted", b"enrollment-tls-canary").await;
}

#[tokio::test]
async fn native_wss_rejects_trusted_wrong_hostname_before_auth() {
    check_transport("hostname", b"reconnect-tls-canary").await;
}

#[tokio::test]
async fn native_wss_rejects_trusted_expired_certificate_before_auth() {
    check_transport("expired", b"reconnect-expiry-canary").await;
}

#[tokio::test]
async fn native_wss_valid_chain_reaches_auth_with_test_only_root() {
    check_transport("trusted", b"positive-tls-canary").await;
}
