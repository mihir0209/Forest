use super::*;
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair, date_time_ymd};
use rustls::pki_types::PrivatePkcs8KeyDer;

pub(super) fn tls_configs(case: &str) -> (tokio_rustls::TlsAcceptor, ControlTransport) {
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
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server_config));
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
    (acceptor, transport)
}

async fn check_transport(case: &str, credential: &[u8]) {
    let (acceptor, transport) = tls_configs(case);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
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

async fn skewed_active_job(master_offset_ms: i64) {
    use axum::{
        Json, Router,
        routing::{get, post},
    };
    let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_address = upstream.local_addr().unwrap();
    let app = Router::new()
        .route("/v1/models", get(|| async { Json(json!({"data":[{"id":"clock-model"}]})) }))
        .route("/v1/chat/completions", post(|| async {
            tokio::time::sleep(Duration::from_secs(22)).await;
            Json(json!({"id":"clock-result","object":"chat.completion","model":"clock-model","choices":[{"index":0,"message":{"role":"assistant","content":"completed beyond the initial lease"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":6,"total_tokens":7}}))
        }));
    let upstream = AbortTask(tokio::spawn(async move {
        axum::serve(upstream, app).await.unwrap();
    }));
    let (acceptor, transport) = tls_configs("trusted");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("wss://{}/ws/v1/workers", listener.local_addr().unwrap());
    let root = std::env::temp_dir().join(format!("forest-clock-skew-{}", protocol::identifier()));
    let mut config = WorkerConfig::new("PC01", &url, root.clone()).unwrap();
    config.openai_compatible = vec![serde_json::from_value(json!({
        "model_id":"clock-endpoint","version":"v1","upstream_model":"clock-model","base_url":format!("http://{upstream_address}/v1"),
        "credential_file":"config/endpoint.token","capabilities":["chat"],"concurrency":1,"resource_class":"endpoint","manifest_sha256":"a".repeat(64)
    })).unwrap()];
    config.create_layout().unwrap();
    secrets::store_token(&root.join("config/worker.token"), b"clock-test-enrollment").unwrap();
    secrets::store_token(&root.join("config/endpoint.token"), b"clock-test-upstream").unwrap();
    let healthy = Arc::new(AtomicBool::new(false));
    let mut runtime = Some(Runtime::new(config.clone(), healthy.clone()).await.unwrap());
    let mut journal = Journal::open(&root.join("state/operations.sqlite")).unwrap();
    let (_metrics, telemetry) = watch::channel(Telemetry {
        disk_free_bytes: Some(1_000_000),
        ..Telemetry::default()
    });
    let shutdown = CancellationToken::new();
    let stop = shutdown.clone();
    let mut worker = AbortTask(tokio::spawn(async move {
        let result = session(
            &config,
            &url,
            &mut runtime,
            &mut journal,
            &telemetry,
            &healthy,
            &stop,
            None,
            &transport,
        )
        .await;
        if let Some(runtime) = runtime.as_mut() {
            runtime.shutdown().await.unwrap();
        }
        result
    }));
    let (socket, _) = listener.accept().await.unwrap();
    let socket = acceptor.accept(socket).await.unwrap();
    let mut socket = tokio_tungstenite::accept_async(socket).await.unwrap();
    let receive = |message: Message| Frame::decode(message.to_text().unwrap()).unwrap();
    let auth = receive(socket.next().await.unwrap().unwrap());
    assert_eq!(auth.kind, "AUTH");
    let master_now = || chrono::Utc::now() + chrono::Duration::milliseconds(master_offset_ms);
    let frame = |kind: &str, data| {
        let mut value = protocol::envelope(kind, "clock-session", data);
        value["ts"] = json!(master_now().to_rfc3339());
        Message::Text(value.to_string().into())
    };
    let welcome = frame(
        "AUTH_OK",
        json!({"worker_id":"PC01","heartbeat_seconds":5,"stale_seconds":20}),
    );
    // Timestamp before outbound delay. A receipt-time anchor would grant the
    // extra 300ms again and break the bounded assignment/renewal checks.
    tokio::time::sleep(Duration::from_millis(300)).await;
    socket.send(welcome).await.unwrap();
    let register = receive(socket.next().await.unwrap().unwrap());
    assert_eq!(register.kind, "REGISTER");
    socket
        .send(frame(
            "RECONCILE",
            json!({"attempts":[],"unknown_attempt_action":"cancel"}),
        ))
        .await
        .unwrap();
    let ready = tokio::time::timeout(Duration::from_secs(7), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let ready = receive(ready);
    assert_eq!(ready.kind, "HEARTBEAT");
    assert_eq!(ready.data["runtime_healthy"], true);
    socket
        .send(frame("LEASE_RENEW", json!({"leases":[]})))
        .await
        .unwrap();
    socket.send(frame("JOB_ASSIGN", json!({
        "worker_id":"PC01","job_id":"clock-job","attempt_id":"clock-attempt","lease_id":"clock-lease",
        "model_id":"clock-endpoint","model_version":"v1","request":{"workload":"text","input":{"messages":[{"role":"user","content":"wait for renewed leases"}],"max_tokens":16}},
        "deadline_at":(master_now()+chrono::Duration::seconds(60)).to_rfc3339(),"lease_seconds":20,"lease_expires_at":(master_now()+chrono::Duration::seconds(20)).to_rfc3339()
    }))).await.unwrap();
    let started = Instant::now();
    let mut accepted = 0;
    let mut renewals = 0;
    let mut sequence = 0;
    loop {
        let receive_by = (Instant::now() + Duration::from_secs(7))
            .min(started + Duration::from_secs(35));
        let message = tokio::time::timeout_at(receive_by, socket.next())
            .await
            .expect("worker completes the renewed job within the bounded test budget")
            .expect("worker keeps the authenticated session open under skew")
            .expect("worker control transport remains live");
        let received = receive(message);
        assert_eq!(received.session_id, "clock-session");
        if received.kind == "HEARTBEAT" {
            renewals += 1;
            socket.send(frame("LEASE_RENEW", json!({"leases":[{"attempt_id":"clock-attempt","lease_id":"clock-lease","expires_at":(master_now()+chrono::Duration::seconds(20)).to_rfc3339()}]}))).await.unwrap();
            continue;
        }
        sequence += 1;
        assert_eq!(received.data["attempt_id"], "clock-attempt");
        assert_eq!(received.data["seq"], sequence);
        match received.kind.as_str() {
            "JOB_ACCEPT" => accepted += 1,
            "JOB_COMPLETE" => {
                assert!(started.elapsed() > Duration::from_secs(20));
                assert_eq!(accepted, 1);
                assert!(renewals >= 4);
                assert_eq!(
                    received.data["result"]["model"],
                    "cluster/clock-endpoint@v1"
                );
                break;
            }
            _ => panic!(
                "unexpected active-job outcome under {master_offset_ms}ms master offset: {}",
                received.kind
            ),
        }
    }
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(3), &mut worker.0)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    drop(upstream);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn native_wss_renews_active_job_with_worker_clock_ahead() {
    skewed_active_job(-32_700).await;
}

#[tokio::test]
async fn native_wss_renews_active_job_with_worker_clock_behind() {
    skewed_active_job(32_700).await;
}
