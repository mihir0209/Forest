use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use ninerouter::{
    cluster::{protocol, signing::Manifest},
    worker::{config::WorkerConfig, runtime::Runtime, secrets},
};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

const TEST_KEY: &[u8] = b"forest-synthetic-endpoint-credential";

fn profile(base: &str) -> Value {
    json!({"model_id":"endpoint-text","version":"v1","upstream_model":"glm-family",
        "response_models":["glm-family","@cf/zai-org/glm-5.3"],"base_url":base,
        "credential_file":"config/endpoint.token","capabilities":["chat","chat-stream"],
        "concurrency":1,"resource_class":"endpoint","manifest_sha256":"a".repeat(64)})
}

fn config(root: PathBuf, profile: Value) -> WorkerConfig {
    let config =
        WorkerConfig::new("endpoint-node", "wss://master.example/ws/v1/workers", root).unwrap();
    let mut value = serde_json::to_value(config).unwrap();
    value["openai_compatible"] = json!([profile]);
    serde_json::from_value(value).unwrap()
}

#[derive(Clone)]
struct Upstream {
    seen: mpsc::UnboundedSender<Value>,
}

async fn models(headers: HeaderMap) -> Response {
    if headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        != Some("Bearer forest-synthetic-endpoint-credential")
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let mut data = (0..3000)
        .map(|index| json!({"id":format!("other-{index}")}))
        .collect::<Vec<_>>();
    data.push(json!({"id":"glm-family"}));
    Json(json!({"object":"list","data":data})).into_response()
}

async fn completion(
    State(state): State<Upstream>,
    headers: HeaderMap,
    Json(input): Json<Value>,
) -> Response {
    if headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        != Some("Bearer forest-synthetic-endpoint-credential")
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let _ = state.seen.send(input.clone());
    let prompt = input["messages"][0]["content"].as_str().unwrap_or_default();
    if prompt == "hang" {
        return std::future::pending().await;
    }
    if prompt == "provider-error" {
        return (StatusCode::NOT_FOUND, Json(json!({"error":{"code":"model_not_found","message":"credential-bearing provider detail"}}))).into_response();
    }
    if prompt == "oversized" {
        if input["stream"] == true {
            return (
                [("content-type", "text/event-stream")],
                format!("data: {}\n\n", "x".repeat(200000)),
            )
                .into_response();
        }
        return ([("content-type", "application/json")], "x".repeat(200000)).into_response();
    }
    if prompt == "primitive-stream" {
        return (
            [("content-type", "text/event-stream")],
            "data: true\n\ndata: [DONE]\n\n",
        )
            .into_response();
    }
    let model = if prompt == "wrong" {
        "substituted-model"
    } else {
        "@cf/zai-org/glm-5.3"
    };
    if input["stream"] == true {
        let text = format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"id":"upstream-id","object":"chat.completion.chunk","model":model,"choices":[{"index":0,"delta":{"content":"🌲"},"finish_reason":null}]}),
            json!({"id":"upstream-id","model":model,"choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"completion_tokens":1,"prompt_tokens":2,"total_tokens":3}})
        );
        return ([("content-type", "text/event-stream")], text).into_response();
    }
    Json(json!({"id":"upstream-id","object":"chat.completion","model":model,"choices":[{"index":0,"message":{"role":"assistant","content":"🌲"},"finish_reason":"stop"}],"usage":{"completion_tokens":1,"prompt_tokens":2,"total_tokens":3}})).into_response()
}

struct Fixture {
    root: PathBuf,
    config: WorkerConfig,
    server: tokio::task::JoinHandle<()>,
    seen: mpsc::UnboundedReceiver<Value>,
}

impl Fixture {
    async fn new() -> Self {
        let root = std::env::temp_dir().join(format!("forest-endpoint-{}", protocol::identifier()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (seen, requests) = mpsc::unbounded_channel();
        let app = Router::new()
            .route("/v1/models", get(models))
            .route("/v1/chat/completions", post(completion))
            .route(
                "/redirect/models",
                get(|| async { (StatusCode::FOUND, [("location", "/v1/models")]) }),
            )
            .with_state(Upstream { seen });
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let config = config(root.clone(), profile(&format!("http://{address}/v1")));
        config.create_layout().unwrap();
        secrets::store_token(&root.join("config/endpoint.token"), TEST_KEY).unwrap();
        Self {
            root,
            config,
            server,
            seen: requests,
        }
    }

    async fn runtime(&self) -> Runtime {
        Runtime::new(self.config.clone(), Arc::new(AtomicBool::new(false)))
            .await
            .unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn input(prompt: &str, stream: bool) -> Value {
    json!({"messages":[{"role":"user","content":prompt}],"model":"caller-model","max_tokens":16,"stream":stream})
}

async fn execute(
    runtime: &mut Runtime,
    input: Value,
    cancel: CancellationToken,
    deadline: Duration,
) -> (anyhow::Result<Value>, Vec<Value>) {
    let (output, mut events) = mpsc::channel(32);
    let (_renew, lease) = watch::channel(tokio::time::Instant::now() + Duration::from_secs(10));
    let result = runtime
        .execute(
            "endpoint-text",
            "v1",
            input,
            cancel,
            lease,
            tokio::time::Instant::now() + deadline,
            output,
        )
        .await;
    let mut chunks = Vec::new();
    while let Ok(value) = events.try_recv() {
        chunks.push(value);
    }
    (result, chunks)
}

#[tokio::test]
async fn endpoint_http_uses_local_credentials_exact_request_and_bounded_aliases_without_gpu_claims()
{
    let mut fixture = Fixture::new().await;
    let mut runtime = fixture.runtime().await;
    assert!(runtime.supports_workload("text", "endpoint-text", "v1"));
    assert!(!runtime.supports_workload("embedding", "endpoint-text", "v1"));
    let inventory = runtime.inventory();
    assert_eq!(inventory[0]["runtime"], "openai-compatible");
    assert_eq!(inventory[0]["resource_class"], "endpoint");
    assert!(!inventory.to_string().contains("endpoint.token"));
    assert!(!inventory.to_string().contains("127.0.0.1"));
    for stream in [false, true] {
        let (result, chunks) = execute(
            &mut runtime,
            input("hello", stream),
            CancellationToken::new(),
            Duration::from_secs(5),
        )
        .await;
        let result = result.unwrap();
        assert_eq!(result["model"], "cluster/endpoint-text@v1");
        assert_eq!(result["choices"][0]["message"]["content"], "🌲");
        assert_eq!(result["usage"]["completion_tokens"], 1);
        assert_eq!(!chunks.is_empty(), stream);
        let request = fixture.seen.recv().await.unwrap();
        assert_eq!(request["model"], "glm-family");
        assert_eq!(request["stream"], stream);
    }
    runtime.stop().await;
}

#[tokio::test]
async fn endpoint_rejects_response_substitution_provider_errors_and_caller_destinations() {
    let fixture = Fixture::new().await;
    let mut runtime = fixture.runtime().await;
    for stream in [false, true] {
        let (result, _) = execute(
            &mut runtime,
            input("wrong", stream),
            CancellationToken::new(),
            Duration::from_secs(5),
        )
        .await;
        assert!(result.is_err());
    }
    for field in ["base_url", "url", "headers", "api_key", "extra_headers"] {
        let mut request = input("hello", false);
        request[field] = json!("caller override");
        assert!(
            execute(
                &mut runtime,
                request,
                CancellationToken::new(),
                Duration::from_secs(5)
            )
            .await
            .0
            .is_err()
        );
    }
    let (result, _) = execute(
        &mut runtime,
        input("provider-error", false),
        CancellationToken::new(),
        Duration::from_secs(5),
    )
    .await;
    let error = format!("{:#}", result.unwrap_err());
    assert!(!error.contains("credential-bearing"));
    assert!(!error.contains("127.0.0.1"));
    assert!(!error.contains(std::str::from_utf8(TEST_KEY).unwrap()));
    assert!(error.contains("model_not_found"));
    runtime.stop().await;
}

#[tokio::test]
async fn endpoint_rejects_redirects_missing_models_unsupported_streaming_and_oversized_output() {
    let mut fixture = Fixture::new().await;
    let mut runtime = fixture.runtime().await;
    for (prompt, stream) in [
        ("oversized", false),
        ("oversized", true),
        ("primitive-stream", true),
    ] {
        assert!(
            execute(
                &mut runtime,
                input(prompt, stream),
                CancellationToken::new(),
                Duration::from_secs(5)
            )
            .await
            .0
            .is_err()
        );
    }
    fixture.config.openai_compatible[0].capabilities = vec!["chat".into()];
    let mut limited = fixture.runtime().await;
    assert!(
        execute(
            &mut limited,
            input("hello", false),
            CancellationToken::new(),
            Duration::from_secs(5)
        )
        .await
        .0
        .is_ok()
    );
    assert!(
        execute(
            &mut limited,
            input("hello", true),
            CancellationToken::new(),
            Duration::from_secs(5)
        )
        .await
        .0
        .is_err()
    );
    fixture.config.openai_compatible[0].upstream_model = "absent-model".into();
    let mut missing = fixture.runtime().await;
    assert!(missing.prepare("endpoint-text", "v1").await.is_err());
    fixture.config.openai_compatible[0].upstream_model = "glm-family".into();
    fixture.config.openai_compatible[0].base_url = fixture.config.openai_compatible[0]
        .base_url
        .trim_end_matches("/v1")
        .to_owned()
        + "/redirect";
    let mut redirected = fixture.runtime().await;
    assert!(redirected.prepare("endpoint-text", "v1").await.is_err());
}

#[cfg(unix)]
#[tokio::test]
async fn endpoint_credentials_reject_world_readable_or_other_files_and_bad_auth() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let fixture = Fixture::new().await;
    let path = fixture.root.join("config/endpoint.token");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert!(
        Runtime::new(fixture.config.clone(), Arc::new(AtomicBool::new(false)))
            .await
            .is_err()
    );
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let moved = fixture.root.join("config/original.token");
    std::fs::rename(&path, &moved).unwrap();
    symlink(&moved, &path).unwrap();
    assert!(
        Runtime::new(fixture.config.clone(), Arc::new(AtomicBool::new(false)))
            .await
            .is_err()
    );
    std::fs::remove_file(&path).unwrap();
    secrets::store_token(&path, b"incorrect-synthetic-key").unwrap();
    let mut runtime = fixture.runtime().await;
    assert!(runtime.prepare("endpoint-text", "v1").await.is_err());
    assert!(!runtime.healthy());
}

#[tokio::test]
async fn worker_cli_initializes_tls_provider_and_rejects_untrusted_control_certificate() {
    use std::process::Stdio;
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let fixture = Fixture::new().await;
    let certificate = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let tls = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(
            vec![certificate.cert.der().clone()],
            rustls_pki_types::PrivatePkcs8KeyDer::from(certificate.signing_key.serialize_der())
                .into(),
        )
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = fixture.config.clone();
    config.control_url = format!("wss://{}/ws/v1/workers", listener.local_addr().unwrap());
    let config_path = fixture.root.join("config/worker.json");
    std::fs::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();
    secrets::store_token(
        &fixture.root.join("config/worker.token"),
        b"synthetic-cli-enrollment",
    )
    .unwrap();
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_9r"))
        .args(["worker", "run", "--config"])
        .arg(&config_path)
        .env_remove("FOREST_CONTROL_URL")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let handshake = tokio::time::timeout(Duration::from_secs(8), async {
        let (socket, _) = listener.accept().await.unwrap();
        tokio_rustls::TlsAcceptor::from(Arc::new(tls))
            .accept(socket)
            .await
    })
    .await
    .expect("worker must reach TLS handshake in its fresh CLI process");
    assert!(
        handshake.is_err(),
        "untrusted control certificate must be rejected"
    );
    assert!(
        child.try_wait().unwrap().is_none(),
        "worker should retry a TLS failure instead of panicking"
    );
    child.start_kill().unwrap();
    let output = child.wait_with_output().await.unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!stderr.contains("panicked"), "{stderr}");
    assert!(
        !stderr.contains("Could not automatically determine"),
        "{stderr}"
    );
}

#[tokio::test]
async fn profile_digest_cli_is_private_non_circular_and_changes_with_semantics() {
    let mut fixture = Fixture::new().await;
    let config_path = fixture.root.join("config/worker.json");
    let digest = |config: &WorkerConfig| {
        std::fs::write(&config_path, serde_json::to_vec(config).unwrap()).unwrap();
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_9r"))
            .args(["worker", "profile-digest", "--config"])
            .arg(&config_path)
            .args(["--profile", "endpoint-text@v1"])
            .env_remove("FOREST_CONTROL_URL")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let digest = String::from_utf8(output.stdout).unwrap();
        assert_eq!(digest.trim().len(), 64);
        assert!(digest.trim().bytes().all(|byte| byte.is_ascii_hexdigit()));
        assert!(!digest.contains(std::str::from_utf8(TEST_KEY).unwrap()));
        digest
    };
    let original = digest(&fixture.config);
    fixture.config.openai_compatible[0].manifest_sha256 = "f".repeat(64);
    assert_eq!(digest(&fixture.config), original);
    fixture.config.openai_compatible[0]
        .response_models
        .push("other-approved-alias".into());
    assert_ne!(digest(&fixture.config), original);
    fixture.config.openai_compatible[0].response_models.pop();
    fixture.config.openai_compatible[0].credential_file = "config/other-key.token".into();
    assert_ne!(digest(&fixture.config), original);
}

#[tokio::test]
async fn endpoint_worker_session_streams_and_cancels_with_contiguous_sequences() {
    use futures_util::{SinkExt, StreamExt};
    use ninerouter::worker::connection;
    use tokio_tungstenite::tungstenite::Message;
    async fn receive(
        socket: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
    ) -> protocol::Frame {
        let message = tokio::time::timeout(Duration::from_secs(8), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        protocol::Frame::decode(message.to_text().unwrap()).unwrap()
    }
    let fixture = Fixture::new().await;
    secrets::store_token(
        &fixture.root.join("config/worker.token"),
        b"synthetic-worker-enrollment",
    )
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws/v1/workers", listener.local_addr().unwrap());
    let shutdown = CancellationToken::new();
    let worker_stop = shutdown.clone();
    let config = fixture.config.clone();
    let worker =
        tokio::spawn(async move { connection::run_loopback_test(config, &url, worker_stop).await });
    let (socket, _) = listener.accept().await.unwrap();
    let mut socket = tokio_tungstenite::accept_async(socket).await.unwrap();
    assert_eq!(receive(&mut socket).await.kind, "AUTH");
    socket
        .send(Message::Text(
            protocol::envelope(
                "AUTH_OK",
                "endpoint-session",
                json!({"worker_id":"endpoint-node","heartbeat_seconds":5,"stale_seconds":20}),
            )
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let register = receive(&mut socket).await;
    assert_eq!(register.kind, "REGISTER");
    assert_eq!(register.data["models"][0]["runtime"], "openai-compatible");
    assert_eq!(register.data["runtime_healthy"], false);
    socket
        .send(Message::Text(
            protocol::envelope(
                "RECONCILE",
                "endpoint-session",
                json!({"attempts":[],"unknown_attempt_action":"cancel"}),
            )
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let heartbeat = receive(&mut socket).await;
    assert_eq!(heartbeat.kind, "HEARTBEAT");
    assert_eq!(heartbeat.data["runtime_healthy"], true);
    assert_eq!(
        heartbeat.data["loaded_models"][0]["resource_class"],
        "endpoint"
    );
    let assignment = |attempt: &str, prompt: &str| {
        protocol::envelope(
            "JOB_ASSIGN",
            "endpoint-session",
            json!({"worker_id":"endpoint-node","job_id":attempt,"attempt_id":attempt,"lease_id":attempt,"model_id":"endpoint-text","model_version":"v1","request":{"workload":"text","input":input(prompt, true)},"deadline_at":(chrono::Utc::now()+chrono::Duration::seconds(30)).to_rfc3339(),"lease_seconds":20,"lease_expires_at":(chrono::Utc::now()+chrono::Duration::seconds(20)).to_rfc3339()}),
        )
    };
    socket
        .send(Message::Text(
            assignment("stream-attempt", "hello").to_string().into(),
        ))
        .await
        .unwrap();
    let mut sequence = 0;
    loop {
        let frame = receive(&mut socket).await;
        if frame.kind == "HEARTBEAT" {
            continue;
        }
        sequence += 1;
        assert_eq!(frame.data["seq"], sequence);
        if frame.kind == "JOB_COMPLETE" {
            assert_eq!(frame.data["result"]["model"], "cluster/endpoint-text@v1");
            break;
        }
        assert!(["JOB_ACCEPT", "TOKEN_BATCH"].contains(&frame.kind.as_str()));
    }
    assert!(sequence >= 3);
    socket
        .send(Message::Text(
            assignment("cancel-attempt", "hang").to_string().into(),
        ))
        .await
        .unwrap();
    let accepted = receive(&mut socket).await;
    assert_eq!(accepted.kind, "JOB_ACCEPT");
    socket.send(Message::Text(protocol::envelope("JOB_CANCEL", "endpoint-session", json!({"job_id":"cancel-attempt","attempt_id":"cancel-attempt","lease_id":"cancel-attempt"})).to_string().into())).await.unwrap();
    let failed = receive(&mut socket).await;
    assert_eq!(failed.kind, "JOB_FAILED");
    assert_eq!(failed.data["seq"], 2);
    assert_eq!(failed.data["cancelled"], true);
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(3), worker)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn endpoint_cancellation_and_deadline_abort_inflight_http() {
    let mut fixture = Fixture::new().await;
    let mut runtime = fixture.runtime().await;
    runtime.prepare("endpoint-text", "v1").await.unwrap();
    let cancel = CancellationToken::new();
    let cancellation = cancel.clone();
    let action = async {
        fixture.seen.recv().await.unwrap();
        cancellation.cancel();
    };
    let request = execute(
        &mut runtime,
        input("hang", true),
        cancel,
        Duration::from_secs(5),
    );
    let ((result, _), _) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(request, action)
    })
    .await
    .unwrap();
    assert!(result.is_err());
    let (result, _) = tokio::time::timeout(
        Duration::from_secs(2),
        execute(
            &mut runtime,
            input("hang", false),
            CancellationToken::new(),
            Duration::from_millis(100),
        ),
    )
    .await
    .unwrap();
    assert!(result.is_err());
    runtime.stop().await;
}

#[test]
fn endpoint_configuration_rejects_unsafe_urls_and_fictional_capacity() {
    let root = std::env::temp_dir().join(format!("forest-config-{}", protocol::identifier()));
    let valid = profile("http://127.0.0.1:9999/v1");
    assert!(config(root.clone(), valid.clone()).validate().is_ok());
    for url in [
        "http://remote.example/v1",
        "https://user:synthetic@remote.example/v1",
        "https://@remote.example/v1",
        "https://remote.example/v1?token=secret",
        "https://remote.example/v1#fragment",
        "file:///tmp/v1",
        "https://remote.example\\evil/v1",
    ] {
        let mut invalid = valid.clone();
        invalid["base_url"] = json!(url);
        assert!(config(root.clone(), invalid).validate().is_err(), "{url}");
    }
    for (field, value) in [
        ("concurrency", json!(2)),
        ("resource_class", json!("gpu")),
        ("capabilities", json!(["embeddings"])),
        ("credential_file", json!("../credential")),
        ("response_models", json!(["*"])),
    ] {
        let mut invalid = valid.clone();
        invalid[field] = value;
        assert!(config(root.clone(), invalid).validate().is_err(), "{field}");
    }
}

#[test]
fn endpoint_manifest_is_explicit_without_weights_and_gpu_profiles_stay_positive() {
    let value = json!({"model_id":"endpoint-text","version":"v1","workload":"text","runtime":"openai-compatible","runtime_version":"openai-compatible-v1","min_vram_mb":0,"min_disk_bytes":0,"files":[],"endpoint_profile":{"profile_sha256":"b".repeat(64),"upstream_model":"glm-family","response_models":["glm-family","@cf/zai-org/glm-5.3"],"capabilities":["chat","chat-stream"],"concurrency":1,"resource_class":"endpoint"}});
    let manifest: Manifest = serde_json::from_value(value.clone()).unwrap();
    manifest.validate().unwrap();
    for (field, invalid) in [
        ("min_vram_mb", json!(1)),
        ("workload", json!("image")),
        ("runtime", json!("llama.cpp")),
        (
            "files",
            json!([{"path":"model.gguf","bytes":1,"sha256":"a".repeat(64),"source_id":"weights"}]),
        ),
    ] {
        let mut changed = value.clone();
        changed[field] = invalid;
        assert!(
            serde_json::from_value::<Manifest>(changed)
                .unwrap()
                .validate()
                .is_err(),
            "{field}"
        );
    }
}
