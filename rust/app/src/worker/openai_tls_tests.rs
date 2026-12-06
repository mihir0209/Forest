use super::*;
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair, date_time_ymd};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn transport(case: &str) {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let mut ca_params = CertificateParams::new(vec!["Forest endpoint test CA".into()]).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca_key = KeyPair::generate().unwrap();
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca_params, ca_key);
    let mut leaf = CertificateParams::new(vec![if case == "hostname" {
        "wrong.example".into()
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
    let config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.der().clone(), ca.der().clone()],
            rustls_pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        )
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let Ok(mut socket) = acceptor.accept(socket).await else {
            return false;
        };
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(socket.read_u8().await.unwrap());
            assert!(request.len() < 16384);
        }
        let request = String::from_utf8(request).unwrap();
        assert!(request.starts_with("GET /v1/models HTTP/1.1\r\n"));
        let body = br#"{"data":[{"id":"exact-upstream"}]}"#;
        socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).as_bytes()).await.unwrap();
        socket.write_all(body).await.unwrap();
        socket.shutdown().await.unwrap();
        true
    });
    let mut builder = client_builder();
    if case != "untrusted" {
        builder = builder
            .add_root_certificate(reqwest::Certificate::from_der(ca.der().as_ref()).unwrap());
    }
    let endpoint = EndpointRuntime {
        profile: EndpointProfile {
            workload: "text".into(),
            artifact_origins: vec![],
            model_id: "tls-endpoint".into(),
            version: "v1".into(),
            upstream_model: "exact-upstream".into(),
            model_discovery: Default::default(),
            response_models: vec!["exact-upstream".into()],
            base_url: format!("https://{address}/v1"),
            credential_file: "config/unused-test-token".into(),
            capabilities: vec!["chat".into()],
            concurrency: 1,
            resource_class: "endpoint".into(),
            manifest_sha256: "a".repeat(64),
            startup: None,
        },
        client: builder.build().unwrap(),
    };
    assert_eq!(endpoint.probe().await.is_ok(), case == "valid", "{case}");
    assert_eq!(
        server.await.unwrap(),
        case == "valid",
        "credentials must not cross an unverified TLS connection"
    );
}

#[tokio::test]
async fn endpoint_https_verifies_trust_hostname_and_expiry() {
    for case in ["valid", "untrusted", "hostname", "expired"] {
        transport(case).await;
    }
}
