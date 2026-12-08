use super::*;
use axum::{Json, Router, extract::State, routing::get};
use std::sync::{Mutex, atomic::AtomicUsize};

#[derive(Clone, Default)]
struct Probe {
    ready: Arc<AtomicBool>,
    held: Arc<AtomicBool>,
    calls: Arc<Mutex<Vec<Instant>>>,
    responses: Arc<AtomicUsize>,
}

async fn models(State(probe): State<Probe>) -> Json<Value> {
    probe.calls.lock().unwrap().push(Instant::now());
    while probe.held.load(Ordering::Acquire) {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let model = if probe.ready.load(Ordering::Acquire) {
        "idle-model"
    } else {
        "wrong-model"
    };
    probe.responses.fetch_add(1, Ordering::Release);
    Json(json!({"data":[{"id":model}]}))
}

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_rustls::server::TlsStream<tokio::net::TcpStream>>;

#[test]
fn idle_retry_backoff_caps_and_resets_after_readiness() {
    let start = Instant::now();
    let mut retry = IdlePreparationRetry::new(start);
    assert!(retry.due(start));
    for (elapsed, delay) in [(0, 1), (1, 2), (3, 4), (7, 8), (15, 16), (31, 30), (61, 30)] {
        let failed = start + Duration::from_secs(elapsed);
        retry.failed(failed);
        assert!(!retry.due(failed + Duration::from_millis(delay * 1000 - 1)));
        assert!(retry.due(failed + Duration::from_secs(delay)));
    }
    let recovered = start + Duration::from_secs(91);
    retry.succeeded();
    assert!(!retry.due(recovered));
    retry.observe_health(false, recovered);
    assert!(!retry.due(recovered + Duration::from_millis(999)));
    assert!(
        retry.due(recovered + Duration::from_secs(1)),
        "runtime health loss restarts at the base delay after readiness"
    );
}

struct IdleWorker {
    root: std::path::PathBuf,
    #[cfg(unix)]
    config: WorkerConfig,
    probe: Probe,
    socket: Socket,
    metrics: watch::Sender<Telemetry>,
    stop: CancellationToken,
    worker: AbortTask<Result<()>>,
    _endpoint: AbortTask<()>,
}

impl IdleWorker {
    async fn new(command: bool) -> Self {
        Self::new_with_model(command, true).await
    }

    async fn new_with_model(command: bool, desired_model: bool) -> Self {
        let endpoint = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint_address = endpoint.local_addr().unwrap();
        let probe = Probe::default();
        let app = Router::new()
            .route("/v1/models", get(models))
            .with_state(probe.clone());
        let endpoint = AbortTask(tokio::spawn(async move {
            axum::serve(endpoint, app).await.unwrap();
        }));
        let (acceptor, transport) = super::tls_tests::tls_configs("trusted");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("wss://{}/ws/v1/workers", listener.local_addr().unwrap());
        let root =
            std::env::temp_dir().join(format!("forest-idle-retry-{}", protocol::identifier()));
        let mut config = WorkerConfig::new("PC01", &url, root.clone()).unwrap();
        if desired_model {
            config.openai_compatible = vec![serde_json::from_value(json!({
            "model_id":"idle-endpoint","version":"v1","upstream_model":"idle-model",
            "base_url":format!("http://{endpoint_address}/v1"),"credential_file":"config/endpoint.token",
            "capabilities":["chat"],"concurrency":1,"resource_class":"endpoint","manifest_sha256":"a".repeat(64)
        })).unwrap()];
        }
        if command {
            config.command_profiles = vec![serde_json::from_value(json!({
                "id":"hold-runtime","executable":"/bin/sh","args":["-c",format!("printf ready > '{}'; sleep 6", root.join("command.started").display())],
                "timeout_secs":10,"max_output_bytes":1024
            })).unwrap()];
        }
        config.create_layout().unwrap();
        secrets::store_token(&root.join("config/worker.token"), b"idle-test-enrollment").unwrap();
        secrets::store_token(&root.join("config/endpoint.token"), b"idle-test-upstream").unwrap();
        let healthy = Arc::new(AtomicBool::new(false));
        let mut runtime = Some(Runtime::new(config.clone(), healthy.clone()).await.unwrap());
        let mut journal = Journal::open(&root.join("state/operations.sqlite")).unwrap();
        let (metrics, telemetry) = watch::channel(Telemetry {
            disk_free_bytes: Some(1_000_000),
            ..Telemetry::default()
        });
        let stop = CancellationToken::new();
        let shutdown = stop.clone();
        let worker_config = config.clone();
        let worker = AbortTask(tokio::spawn(async move {
            let result = session(
                &worker_config,
                &url,
                &mut runtime,
                &mut journal,
                &telemetry,
                &healthy,
                &shutdown,
                None,
                &transport,
            )
            .await;
            if let Some(runtime) = runtime.as_mut() {
                runtime.shutdown().await.unwrap();
            }
            result
        }));
        let (socket, _) = tokio::time::timeout(Duration::from_secs(3), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let socket = acceptor.accept(socket).await.unwrap();
        let socket = tokio_tungstenite::accept_async(socket).await.unwrap();
        let mut fixture = Self {
            root,
            #[cfg(unix)]
            config,
            probe,
            socket,
            metrics,
            stop,
            worker,
            _endpoint: endpoint,
        };
        let auth = fixture.receive().await;
        assert_eq!(auth.kind, "AUTH");
        assert_eq!(auth.data["token"], "idle-test-enrollment");
        fixture
            .send(
                "AUTH_OK",
                json!({"worker_id":"PC01","heartbeat_seconds":5,"stale_seconds":20}),
            )
            .await;
        let register = fixture.receive().await;
        assert_eq!(register.kind, "REGISTER");
        assert_eq!(register.data["runtime_healthy"], false);
        fixture
    }

    async fn send(&mut self, kind: &str, data: Value) {
        self.socket
            .send(Message::Text(
                protocol::envelope(kind, "idle-session", data)
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
    }

    async fn reconcile(&mut self) {
        self.send(
            "RECONCILE",
            json!({"attempts":[],"unknown_attempt_action":"cancel"}),
        )
        .await;
    }

    async fn receive(&mut self) -> Frame {
        let message = tokio::time::timeout(Duration::from_secs(7), self.socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let frame = Frame::decode(message.to_text().unwrap()).unwrap();
        assert_eq!(
            frame.session_id,
            if frame.kind == "AUTH" {
                ""
            } else {
                "idle-session"
            }
        );
        frame
    }

    async fn ready(&mut self) {
        tokio::time::timeout(Duration::from_secs(12), async {
            loop {
                self.send("LEASE_RENEW", json!({"leases":[]})).await;
                let heartbeat = self.receive().await;
                assert_eq!(
                    heartbeat.kind, "HEARTBEAT",
                    "recovery must stay on the original registered session"
                );
                if heartbeat.data["runtime_healthy"] == true {
                    assert_eq!(heartbeat.data["loaded_models"].as_array().unwrap().len(), 1);
                    assert_eq!(
                        heartbeat.data["loaded_models"][0]["model_id"],
                        "idle-endpoint"
                    );
                    assert_eq!(heartbeat.data["loaded_models"][0]["version"], "v1");
                    break;
                }
                assert_eq!(heartbeat.data["loaded_models"], json!([]));
            }
        })
        .await
        .expect("failed initial probe must recover in the same authenticated WSS session");
    }

    async fn close(mut self) {
        self.stop.cancel();
        tokio::time::timeout(Duration::from_secs(2), &mut self.worker.0)
            .await
            .expect("idle retry shutdown must remain prompt")
            .unwrap()
            .unwrap();
        drop(self.socket);
        std::fs::remove_dir_all(self.root).unwrap();
    }
}

#[tokio::test]
async fn native_wss_idle_probe_failure_recovers_with_paced_retries_without_reconnect() {
    let mut fixture = IdleWorker::new(false).await;
    fixture.reconcile().await;
    let unhealthy = fixture.receive().await;
    assert_eq!(unhealthy.kind, "HEARTBEAT");
    assert_eq!(unhealthy.data["runtime_healthy"], false);
    assert_eq!(unhealthy.data["loaded_models"], json!([]));
    tokio::time::timeout(Duration::from_secs(6), async {
        loop {
            if fixture.probe.calls.lock().unwrap().len() >= 2
                && fixture.probe.responses.load(Ordering::Acquire) >= 2
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("two failed endpoint probes must complete before enabling recovery");
    fixture.probe.ready.store(true, Ordering::Release);
    fixture.ready().await;
    let calls = fixture.probe.calls.lock().unwrap().clone();
    // Runtime health checks may issue another successful probe before the next
    // heartbeat. Readiness on the original session proves recovery; only the
    // first failed-probe intervals belong to the retry backoff contract.
    assert!(calls.len() >= 3, "failed probes must be followed by recovery");
    for (pair, minimum) in calls.windows(2).zip([900, 1900]) {
        assert!(
            pair[1].duration_since(pair[0]) >= Duration::from_millis(minimum),
            "consecutive failed probes must have increasing backoff"
        );
    }
    fixture.close().await;
}

#[tokio::test]
async fn native_wss_idle_runtime_health_loss_recovers_without_reconnect() {
    let mut fixture = IdleWorker::new(false).await;
    fixture.probe.ready.store(true, Ordering::Release);
    fixture.reconcile().await;
    fixture.ready().await;

    let healthy_probes = fixture.probe.responses.load(Ordering::Acquire);
    fixture.probe.ready.store(false, Ordering::Release);
    let unhealthy = tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            fixture.send("LEASE_RENEW", json!({"leases":[]})).await;
            let heartbeat = fixture.receive().await;
            assert_eq!(heartbeat.kind, "HEARTBEAT");
            if heartbeat.data["runtime_healthy"] == false {
                break heartbeat;
            }
        }
    })
    .await
    .expect("degraded endpoint must become visible in a heartbeat on the original WSS session");
    assert_eq!(unhealthy.data["loaded_models"], json!([]));
    assert!(
        fixture.probe.responses.load(Ordering::Acquire) > healthy_probes,
        "the runtime health monitor must probe the degraded local endpoint"
    );

    let failed_probe_count = fixture.probe.responses.load(Ordering::Acquire);
    fixture.probe.ready.store(true, Ordering::Release);
    fixture.ready().await;
    assert!(
        fixture.probe.responses.load(Ordering::Acquire) > failed_probe_count,
        "readiness must return only after the endpoint is probed again"
    );
    fixture.close().await;
}

#[tokio::test]
async fn native_wss_idle_preparation_waits_for_reconciliation_and_valid_resources() {
    let mut fixture = IdleWorker::new(false).await;
    fixture.probe.ready.store(true, Ordering::Release);
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert!(fixture.probe.calls.lock().unwrap().is_empty());
    fixture
        .metrics
        .send_modify(|metrics| metrics.disk_free_bytes = Some(0));
    fixture.reconcile().await;
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert!(
        fixture.probe.calls.lock().unwrap().is_empty(),
        "invalid resources must not start idle preparation"
    );
    fixture
        .metrics
        .send_modify(|metrics| metrics.disk_free_bytes = Some(1_000_000));
    fixture.ready().await;
    fixture.close().await;
}

#[tokio::test]
async fn native_wss_idle_preparation_does_not_run_without_an_active_undrained_model() {
    let mut fixture = IdleWorker::new_with_model(false, false).await;
    fixture.reconcile().await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert!(
        fixture.probe.calls.lock().unwrap().is_empty(),
        "an empty desired inventory must remain idle"
    );
    fixture.close().await;

    let mut fixture = IdleWorker::new(false).await;
    std::fs::write(fixture.root.join("state/active-models.json"), br#"{"initialized":true,"current":{"model_id":"idle-endpoint","version":"v1"},"previous":null,"drained":true}"#).unwrap();
    fixture.reconcile().await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert!(
        fixture.probe.calls.lock().unwrap().is_empty(),
        "drained runtime must not warm up or retry"
    );
    fixture.close().await;
}

#[tokio::test]
async fn native_wss_idle_preparation_shutdown_cancels_a_blocked_probe() {
    let mut fixture = IdleWorker::new(false).await;
    fixture.probe.held.store(true, Ordering::Release);
    fixture.reconcile().await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while fixture.probe.calls.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let probe = fixture.probe.clone();
    fixture.close().await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(
        probe.calls.lock().unwrap().len(),
        1,
        "shutdown must not leave a retry running"
    );
    probe.held.store(false, Ordering::Release);
}

#[cfg(unix)]
#[tokio::test]
async fn native_wss_signed_operation_cancels_warmup_and_owns_runtime_until_terminal() {
    use crate::cluster::signing::{Action, Operation, SigningService};
    use base64::{Engine, engine::general_purpose::STANDARD};
    use ring::signature::{Ed25519KeyPair, KeyPair};
    let mut fixture = IdleWorker::new(true).await;
    let document = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    let key = Ed25519KeyPair::from_pkcs8(document.as_ref()).unwrap();
    std::fs::write(
        fixture.root.join("config/deployment-public.pem"),
        STANDARD.encode(key.public_key().as_ref()),
    )
    .unwrap();
    let signer =
        SigningService::new(Some(&STANDARD.encode(document.as_ref())), None, vec![]).unwrap();
    let now = chrono::Utc::now().timestamp();
    let profile = &fixture.config.command_profiles[0];
    let signed = signer
        .sign(Operation {
            operation_id: "idle-operation".into(),
            nonce: "idle-nonce".into(),
            target_worker_id: "PC01".into(),
            action: Action::ExecuteCommand,
            manifest_sha256: String::new(),
            issued_at: now,
            expires_at: now + 60,
            model_id: None,
            version: None,
            manifest: None,
            sources: Default::default(),
            command: Some(super::super::command_config::SignedCommand {
                input: super::super::command_config::CommandInput {
                    profile_id: "hold-runtime".into(),
                    arguments: vec![],
                    shell_command: None,
                },
                profile_sha256: profile.inventory().unwrap().profile_sha256,
            }),
            transfer: None,
        })
        .unwrap();
    fixture.probe.held.store(true, Ordering::Release);
    fixture.reconcile().await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while fixture.probe.calls.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    fixture
        .send("MODEL_OPERATION", json!({"signed":signed}))
        .await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while !fixture.root.join("command.started").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("pending signed operation must cancel the blocked warmup promptly");
    fixture.probe.ready.store(true, Ordering::Release);
    fixture.probe.held.store(false, Ordering::Release);
    let mut saw_heartbeat = false;
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            fixture.send("LEASE_RENEW", json!({"leases":[]})).await;
            let frame = fixture.receive().await;
            if frame.kind == "OP_RESULT" {
                assert_eq!(frame.data["success"], true);
                break;
            }
            if frame.kind == "HEARTBEAT" {
                saw_heartbeat = true;
                assert_eq!(frame.data["runtime_healthy"], false);
                assert_eq!(frame.data["loaded_models"], json!([]));
                assert_eq!(
                    fixture.probe.calls.lock().unwrap().len(),
                    1,
                    "idle retry must not steal an operation-owned runtime"
                );
            } else {
                assert!(matches!(frame.kind.as_str(), "OP_PROGRESS" | "REGISTER"));
            }
        }
    })
    .await
    .unwrap();
    assert!(
        saw_heartbeat,
        "control heartbeat must progress during the signed operation"
    );
    fixture.ready().await;
    fixture.close().await;
}
