use ninerouter::{
    cluster::protocol::{self, Frame},
    worker::{
        config::WorkerConfig,
        journal::{AttemptIdentity, BeginOutcome, Journal},
        runtime::{OffloadEvidence, verify_inventory},
        sse::SseDecoder,
        telemetry,
    },
};
use serde_json::json;
use std::path::PathBuf;

#[cfg(unix)]
use ninerouter as worker_fixture_api;

#[cfg(unix)]
#[path = "fixtures/worker.rs"]
mod fixture;

#[cfg(unix)]
static ENVIRONMENT: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn scratch(label: &str) -> PathBuf {
    let root =
        std::env::temp_dir().join(format!("forest-worker-{label}-{}", protocol::identifier()));
    std::fs::create_dir_all(&root).unwrap();
    root
}

#[test]
fn direction_validation_rejects_worker_frames_and_stale_envelopes() {
    assert!(
        Frame::decode_master(&protocol::envelope("AUTH_OK", "session", json!({})).to_string())
            .is_ok()
    );
    assert!(
        Frame::decode_master(&protocol::envelope("HEARTBEAT", "session", json!({})).to_string())
            .is_err()
    );
    assert!(
        Frame::decode_master(&protocol::envelope("JOB_ASSIGN", "", json!({})).to_string()).is_err()
    );
    assert!(
        Frame::decode(&protocol::envelope("AUTH_OK", "session", json!({})).to_string()).is_err()
    );
}

#[test]
fn gpu_offload_requires_positive_layers_and_vram_evidence() {
    let mut evidence = OffloadEvidence::default();
    evidence.observe("llama_model_load: offloaded 0/33 layers to GPU");
    assert!(!evidence.proven(Some(50), Some(1000)));
    evidence.observe("llama_model_load: offloaded 33/33 layers to GPU");
    assert!(evidence.proven(Some(50), Some(1000)));
    assert!(!evidence.proven(Some(1000), Some(1000)));
    assert!(!evidence.proven(None, Some(1000)));
    evidence.observe("CUDA error: out of memory");
    assert!(!evidence.proven(Some(50), Some(1000)));
}

#[test]
fn sse_preserves_split_utf8_tool_calls_and_usage() {
    let text = "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"🌲\",\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"{}\"}}]},\"finish_reason\":null}]}\r\n\r\ndata: {\"choices\":[],\"usage\":{\"completion_tokens\":1}}\n\ndata: [DONE]\n\n";
    let mut parser = SseDecoder::default();
    let mut events = Vec::new();
    for byte in text.as_bytes() {
        events.extend(parser.push(&[*byte]).unwrap());
    }
    parser.finish().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0]["choices"][0]["delta"]["content"], "🌲");
    assert_eq!(
        events[0]["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"],
        "{}"
    );
    assert_eq!(events[1]["usage"]["completion_tokens"], 1);
    assert!(parser.done());
    let mut oversized = SseDecoder::default();
    assert!(
        oversized
            .push(&vec![b'a'; protocol::MAX_FRAME_BYTES + 1])
            .is_err()
    );
}

#[test]
fn telemetry_parses_multiple_gpus_and_unavailable_fields_honestly() {
    let gpus = telemetry::parse_gpu_csv("\"NVIDIA, Test\", 555.1, 24576, 100, 24476, 0, 32\nRTX 3050, 555.1, 4096, 256, 3840, [N/A], N/A\n").unwrap();
    assert_eq!(gpus.len(), 2);
    assert_eq!(gpus[0].name, "NVIDIA, Test");
    assert_eq!(gpus[1].utilization_percent, None);
    assert_eq!(gpus[1].temperature_c, None);
    assert_eq!(gpus[0].memory_free_mb, Some(24476));
    assert!(telemetry::parse_gpu_csv("bad csv").is_err());
    assert!(telemetry::parse_gpu_csv("GPU, v1, 4096, 0, -1, 0, 20").is_err());
    assert!(telemetry::disk_free_bytes(&std::env::temp_dir()).unwrap() > 0);
}

#[test]
fn attempts_are_durable_bound_to_session_and_never_restart() {
    let root = scratch("journal");
    let path = root.join("journal.sqlite");
    let identity = AttemptIdentity {
        job_id: "job".into(),
        attempt_id: "attempt".into(),
        lease_id: "lease".into(),
        session_id: "session".into(),
    };
    {
        let mut journal = Journal::open(&path).unwrap();
        assert_eq!(
            journal
                .begin_attempt(&identity, &json!({"input":"hello"}))
                .unwrap(),
            BeginOutcome::New
        );
        assert_eq!(journal.next_attempt_sequence("attempt").unwrap(), 1);
    }
    let mut journal = Journal::open(&path).unwrap();
    journal.interrupt_attempts().unwrap();
    assert!(matches!(
        journal
            .begin_attempt(&identity, &json!({"input":"hello"}))
            .unwrap(),
        BeginOutcome::Existing(_)
    ));
    assert!(
        journal
            .begin_attempt(&identity, &json!({"input":"changed"}))
            .is_err()
    );
    let mut other = identity.clone();
    other.session_id = "new-session".into();
    assert!(
        journal
            .begin_attempt(&other, &json!({"input":"hello"}))
            .is_err()
    );
    assert_eq!(journal.active_attempts().unwrap()[0]["seq"], 1);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn unprovisioned_worker_can_bootstrap_but_cannot_claim_models() {
    let root = scratch("bootstrap");
    let config =
        WorkerConfig::new("PC01", "wss://master.example/ws/v1/workers", root.clone()).unwrap();
    assert!(verify_inventory(&config).unwrap().is_empty());
    let mut invalid = config.clone();
    invalid.heartbeat_secs = 1;
    assert!(invalid.validate().is_err());
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn live_native_embedding_assignment_completes_with_contiguous_seq_and_no_tokens() {
    use futures_util::{SinkExt, StreamExt};
    use ninerouter::worker::{connection, secrets};
    use tokio_tungstenite::{WebSocketStream, tungstenite::Message};
    use tokio_util::sync::CancellationToken;
    async fn receive(socket: &mut WebSocketStream<tokio::net::TcpStream>) -> Frame {
        Frame::decode(
            tokio::time::timeout(std::time::Duration::from_secs(7), socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .to_text()
                .unwrap(),
        )
        .unwrap()
    }
    let _environment = ENVIRONMENT.lock().await;
    let mut fixture = fixture::Fixture::new("embedding").await;
    fixture.config.llama.as_mut().unwrap().models[0].workload = "embedding".into();
    let mut old_config = serde_json::to_value(&fixture.config).unwrap();
    old_config["llama"]["models"][0]
        .as_object_mut()
        .unwrap()
        .remove("workload");
    let old_config: WorkerConfig = serde_json::from_value(old_config).unwrap();
    assert_eq!(old_config.llama.unwrap().models[0].workload, "text");
    secrets::store_token(
        &fixture.root.join("config/worker.token"),
        b"fixture-credential",
    )
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws/v1/workers", listener.local_addr().unwrap());
    let shutdown = CancellationToken::new();
    let stop = shutdown.clone();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(socket).await.unwrap();
        assert_eq!(receive(&mut socket).await.kind, "AUTH");
        socket
            .send(Message::Text(
                protocol::envelope(
                    "AUTH_OK",
                    "embedding-session",
                    json!({"worker_id":"PC01","heartbeat_seconds":5,"stale_seconds":20}),
                )
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
        let registered = receive(&mut socket).await;
        assert_eq!(registered.kind, "REGISTER");
        assert_eq!(registered.data["models"][0]["workload"], "embedding");
        assert_eq!(registered.data["runtime_healthy"], false);
        socket
            .send(Message::Text(
                protocol::envelope(
                    "RECONCILE",
                    "embedding-session",
                    json!({"attempts":[],"unknown_attempt_action":"cancel"}),
                )
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
        loop {
            let heartbeat = receive(&mut socket).await;
            assert_eq!(heartbeat.kind, "HEARTBEAT");
            if heartbeat.data["runtime_healthy"] == true {
                break;
            }
        }
        let assignment = |attempt: &str, workload: &str| {
            protocol::envelope(
                "JOB_ASSIGN",
                "embedding-session",
                json!({"worker_id":"PC01","job_id":attempt,"attempt_id":attempt,"lease_id":attempt,"model_id":"tree","model_version":"v1","request":{"workload":workload,"input":{"model":"spoofed","input":["tree","forest"],"dimensions":3}},"deadline_at":(chrono::Utc::now()+chrono::Duration::seconds(20)).to_rfc3339(),"lease_seconds":20,"lease_expires_at":(chrono::Utc::now()+chrono::Duration::seconds(20)).to_rfc3339()}),
            )
        };
        socket
            .send(Message::Text(
                assignment("wrong-workload", "text").to_string().into(),
            ))
            .await
            .unwrap();
        let rejected = receive(&mut socket).await;
        assert_eq!(rejected.kind, "JOB_REJECT");
        assert_eq!(rejected.data["seq"], 1);
        socket
            .send(Message::Text(
                assignment("embedding-attempt", "embedding")
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        let accept = receive(&mut socket).await;
        assert_eq!(accept.kind, "JOB_ACCEPT");
        assert_eq!(accept.data["seq"], 1);
        let completion = receive(&mut socket).await;
        assert_eq!(completion.kind, "JOB_COMPLETE");
        assert_eq!(completion.data["seq"], 2);
        assert_eq!(completion.session_id, "embedding-session");
        assert_eq!(completion.data["job_id"], "embedding-attempt");
        assert_eq!(completion.data["lease_id"], "embedding-attempt");
        assert_eq!(completion.data["result"]["model"], "cluster/tree@v1");
        assert_eq!(
            completion.data["result"]["data"].as_array().unwrap().len(),
            2
        );
        assert!(completion.data["result"].get("_forest_timing").is_none());
        assert!(completion.data["timing"]["inference_ms"].as_u64().is_some());
        stop.cancel();
    });
    tokio::time::timeout(
        std::time::Duration::from_secs(20),
        connection::run_loopback_test(fixture.config.clone(), &url, shutdown),
    )
    .await
    .unwrap()
    .unwrap();
    server.await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn embedding_runtime_uses_fixed_profile_exact_loopback_identity_and_bounded_vectors() {
    use ninerouter::worker::runtime::Runtime;
    use std::sync::{Arc, atomic::AtomicBool};
    use tokio::sync::{mpsc, watch};
    use tokio_util::sync::CancellationToken;
    let _environment = ENVIRONMENT.lock().await;
    for mode in [
        "embedding",
        "embedding-wrong",
        "embedding-count",
        "embedding-index",
        "embedding-dimensions",
        "embedding-width",
        "embedding-nan",
        "embedding-oversized",
        "cpu",
        "wrong",
    ] {
        let mut fixture = fixture::Fixture::new(mode).await;
        fixture.config.llama.as_mut().unwrap().models[0].workload = "embedding".into();
        let mut runtime = Runtime::new(fixture.config.clone(), Arc::new(AtomicBool::new(false)))
            .await
            .unwrap();
        assert!(runtime.supports_workload("embedding", "tree", "v1"));
        assert!(!runtime.supports_workload("text", "tree", "v1"));
        assert!(!runtime.supports_workload("embedding", "tree", "wrong"));
        assert_eq!(runtime.inventory()[0]["workload"], "embedding");
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        let (_lease, rx) = watch::channel(deadline);
        let (output, mut batches) = mpsc::channel(4);
        let result=runtime.execute_embedding("tree","v1",json!({"model":"untrusted","input":["tree","forest"],"dimensions":3,"encoding_format":"float"}),CancellationToken::new(),rx,deadline,output).await;
        if mode == "embedding" {
            let result = result.unwrap();
            assert_eq!(result["model"], "cluster/tree@v1");
            assert_eq!(
                result["data"][1],
                json!({"object":"embedding","index":1,"embedding":[0.25,-0.5,0.75]})
            );
            assert_eq!(result["usage"]["total_tokens"], 4);
            assert!(result["_forest_timing"]["inference_ms"].as_u64().is_some());
            assert!(result["_forest_timing"]["load_ms"].as_u64().is_some());
            assert!(runtime.healthy());
            let args: serde_json::Value =
                serde_json::from_str(&fixture::wait_file(&fixture.root.join("runtime.args")).await)
                    .unwrap();
            assert_eq!(
                &args.as_array().unwrap()[12..],
                &[json!("--embedding"), json!("--pooling"), json!("mean")]
            );
            let request: serde_json::Value = serde_json::from_str(
                &std::fs::read_to_string(fixture.root.join("request.json")).unwrap(),
            )
            .unwrap();
            assert_eq!(
                request["model"],
                fixture
                    .root
                    .join("models/tree.gguf")
                    .to_string_lossy()
                    .as_ref()
            );
            assert!(request.get("stream").is_none());
            for input in [json!("tree"), json!([1, 2]), json!([[1, 2], [3]])] {
                let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
                let (_lease, rx) = watch::channel(deadline);
                let (output, _) = mpsc::channel(1);
                let result = runtime
                    .execute_embedding(
                        "tree",
                        "v1",
                        json!({"input":input}),
                        CancellationToken::new(),
                        rx,
                        deadline,
                        output,
                    )
                    .await
                    .unwrap();
                assert_eq!(result["model"], "cluster/tree@v1");
            }
        } else {
            assert!(result.is_err(), "{mode}: {result:?}");
            assert!(!runtime.healthy());
        }
        assert!(
            batches.try_recv().is_err(),
            "Embedding must never emit TOKEN_BATCH"
        );
        runtime.stop().await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn embedding_input_and_workload_rejection_precedes_runtime_start() {
    use ninerouter::worker::runtime::Runtime;
    use std::sync::{Arc, atomic::AtomicBool};
    use tokio::sync::{mpsc, watch};
    use tokio_util::sync::CancellationToken;
    let _environment = ENVIRONMENT.lock().await;
    let mut fixture = fixture::Fixture::new("embedding").await;
    fixture.config.llama.as_mut().unwrap().models[0].workload = "embedding".into();
    let mut runtime = Runtime::new(fixture.config.clone(), Arc::new(AtomicBool::new(false)))
        .await
        .unwrap();
    for input in [
        json!({"input":[]}),
        json!({"input":"x","dimensions":0}),
        json!({"input":"x","dimensions":4097}),
        json!({"input":"x","encoding_format":"base64"}),
        json!({"input":vec!["x";33]}),
        json!({"input":vec![vec![1];33]}),
        json!({"input":"x".repeat(32769)}),
    ] {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        let (_lease, rx) = watch::channel(deadline);
        let (output, _) = mpsc::channel(1);
        assert!(
            runtime
                .execute_embedding(
                    "tree",
                    "v1",
                    input,
                    CancellationToken::new(),
                    rx,
                    deadline,
                    output
                )
                .await
                .is_err()
        );
    }
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    let (_lease, rx) = watch::channel(deadline);
    let (output, _) = mpsc::channel(1);
    assert!(
        runtime
            .execute(
                "tree",
                "v1",
                json!({"messages":[]}),
                CancellationToken::new(),
                rx,
                deadline,
                output
            )
            .await
            .is_err()
    );
    assert!(!fixture.root.join("runtime.pid").exists());
    fixture.config.llama.as_mut().unwrap().models[0].workload = "image".into();
    assert!(fixture.config.validate().is_err());
}

#[cfg(unix)]
#[tokio::test]
async fn embedding_cancellation_and_expiry_abort_loopback_and_process_tree() {
    use ninerouter::worker::runtime::Runtime;
    use std::sync::{Arc, atomic::AtomicBool};
    use tokio::sync::{mpsc, watch};
    use tokio_util::sync::CancellationToken;
    let _environment = ENVIRONMENT.lock().await;
    for cancelled in [true, false] {
        let mut fixture = fixture::Fixture::new("embedding-hang").await;
        fixture.config.llama.as_mut().unwrap().models[0].workload = "embedding".into();
        let mut runtime = Runtime::new(fixture.config.clone(), Arc::new(AtomicBool::new(false)))
            .await
            .unwrap();
        runtime.prepare("tree", "v1").await.unwrap();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        let (lease, rx) = watch::channel(deadline);
        let (output, _) = mpsc::channel(1);
        let cancel = CancellationToken::new();
        let control = cancel.clone();
        let root = fixture.root.clone();
        let task = tokio::spawn(async move {
            let result = runtime
                .execute_embedding(
                    "tree",
                    "v1",
                    json!({"input":"tree"}),
                    cancel,
                    rx,
                    deadline,
                    output,
                )
                .await;
            (runtime, result)
        });
        fixture::wait_file(&root.join("request.started")).await;
        if cancelled {
            control.cancel();
        } else {
            lease.send_replace(tokio::time::Instant::now());
        }
        let (mut runtime, result) = tokio::time::timeout(std::time::Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap();
        assert!(result.is_err());
        assert!(!runtime.healthy());
        for file in ["runtime.pid", "descendant.pid"] {
            fixture::assert_process_stopped(
                fixture::wait_file(&root.join(file)).await.parse().unwrap(),
            )
            .await;
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn pinned_runtime_streams_split_sse_and_preserves_completion_contract() {
    use ninerouter::worker::runtime::Runtime;
    use std::sync::{Arc, atomic::AtomicBool};
    use tokio::sync::{mpsc, watch};
    use tokio_util::sync::CancellationToken;
    let _environment = ENVIRONMENT.lock().await;
    let fixture = fixture::Fixture::new("stream").await;
    let mut runtime = Runtime::new(fixture.config.clone(), Arc::new(AtomicBool::new(false)))
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    let (_lease, rx) = watch::channel(deadline);
    let (out, mut batches) = mpsc::channel(32);
    let result = runtime.execute("tree", "v1", json!({"model":"untrusted-model","messages":[{"role":"user","content":"hello"}],"max_tokens":10}), CancellationToken::new(), rx, deadline, out).await.unwrap();
    assert_eq!(result["choices"][0]["message"]["content"], "🌲");
    assert_eq!(
        result["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
        "grow"
    );
    assert_eq!(
        result["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"],
        "{}"
    );
    assert_eq!(result["choices"][0]["finish_reason"], "tool_calls");
    assert_eq!(result["usage"]["total_tokens"], 4);
    let timing = &result["_forest_timing"];
    assert_eq!(timing["completion_tokens"], 2);
    assert!(timing["load_ms"].as_u64().is_some());
    assert!(timing["inference_ms"].as_u64().unwrap() >= timing["first_token_ms"].as_u64().unwrap());
    assert!(timing["generation_ms"].as_u64().unwrap() <= timing["inference_ms"].as_u64().unwrap());
    let mut count = 0;
    while let Ok(batch) = batches.try_recv() {
        count += batch["tokens"].as_array().unwrap().len();
    }
    assert_eq!(count, 3);
    assert!(runtime.healthy());
    runtime.stop().await;
    let log = std::fs::read_to_string(fixture.root.join("logs/llama-stderr.log")).unwrap();
    assert!(log.contains("offloaded 33/33 layers to GPU"));
    assert!(!log.contains("sensitive prompt"));
}

#[cfg(unix)]
#[tokio::test]
async fn runtime_rejects_cpu_fallback_wrong_model_hash_and_crash() {
    use ninerouter::worker::runtime::Runtime;
    use std::sync::{Arc, atomic::AtomicBool};
    let _environment = ENVIRONMENT.lock().await;
    for mode in ["cpu", "wrong", "crash"] {
        let fixture = fixture::Fixture::new(mode).await;
        let healthy = Arc::new(AtomicBool::new(false));
        let mut runtime = Runtime::new(fixture.config.clone(), healthy).await.unwrap();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            runtime.prepare("tree", "v1"),
        )
        .await
        .unwrap();
        assert!(result.is_err(), "{mode}");
        assert!(!runtime.healthy());
        let pid: i32 = fixture::wait_file(&fixture.root.join("runtime.pid"))
            .await
            .parse()
            .unwrap();
        fixture::assert_process_stopped(pid).await;
    }
    let fixture = fixture::Fixture::new("stream").await;
    fixture::set_mode(&fixture.root.join("models/tree.gguf"), 0o644);
    std::fs::write(fixture.root.join("models/tree.gguf"), b"changed").unwrap();
    fixture::set_mode(&fixture.root.join("models/tree.gguf"), 0o444);
    assert!(
        Runtime::new(fixture.config.clone(), Arc::new(AtomicBool::new(false)))
            .await
            .is_err()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn cancellation_and_lease_expiry_abort_http_and_kill_descendants() {
    use ninerouter::worker::runtime::Runtime;
    use std::sync::{Arc, atomic::AtomicBool};
    use tokio::sync::{mpsc, watch};
    use tokio_util::sync::CancellationToken;
    let _environment = ENVIRONMENT.lock().await;
    for cancelled in [true, false] {
        let fixture = fixture::Fixture::new("hang").await;
        let mut runtime = Runtime::new(fixture.config.clone(), Arc::new(AtomicBool::new(false)))
            .await
            .unwrap();
        let loaded = runtime.loaded_models();
        assert_eq!(*loaded.borrow(), json!([]));
        runtime.prepare("tree", "v1").await.unwrap();
        assert_eq!(loaded.borrow()[0]["model_id"], "tree");
        let pid: i32 = fixture::wait_file(&fixture.root.join("descendant.pid"))
            .await
            .parse()
            .unwrap();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        let lease = if cancelled {
            deadline
        } else {
            tokio::time::Instant::now() + std::time::Duration::from_millis(250)
        };
        let (_lease, rx) = watch::channel(lease);
        let (out, _batches) = mpsc::channel(1);
        let cancel = CancellationToken::new();
        let trigger = cancel.clone();
        let started = fixture.root.join("request.started");
        let action = tokio::spawn(async move {
            fixture::wait_file(&started).await;
            if cancelled {
                trigger.cancel();
            }
        });
        let result = runtime
            .execute(
                "tree",
                "v1",
                json!({"messages":[],"max_tokens":10}),
                cancel,
                rx,
                deadline,
                out,
            )
            .await;
        action.await.unwrap();
        assert!(result.is_err());
        assert!(!runtime.healthy());
        assert_eq!(*loaded.borrow(), json!([]));
        fixture::assert_process_stopped(pid).await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn control_reconnect_persists_exchange_registers_honestly_and_deduplicates() {
    use futures_util::{SinkExt, StreamExt};
    use ninerouter::worker::{connection, secrets};
    use std::time::Duration;
    use tokio_tungstenite::tungstenite::Message;
    use tokio_util::sync::CancellationToken;
    let _environment = ENVIRONMENT.lock().await;
    let root = scratch("control");
    let config =
        WorkerConfig::new("PC01", "wss://master.example/ws/v1/workers", root.clone()).unwrap();
    config.create_layout().unwrap();
    secrets::store_token(&root.join("config/worker.token"), b"enrollment-only").unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws/v1/workers", listener.local_addr().unwrap());
    let shutdown = CancellationToken::new();
    let stop = shutdown.clone();
    let server_root = root.clone();
    let server = tokio::spawn(async move {
        for (session, credential) in [
            ("session-1", "enrollment-only"),
            ("session-2", "reconnect-only"),
        ] {
            let (socket, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
            let auth: serde_json::Value =
                serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
            assert_eq!(auth["type"], "AUTH");
            assert_eq!(auth["session_id"], "");
            assert_eq!(auth["worker_id"], "PC01");
            assert_eq!(auth["token"], credential);
            ws.send(Message::Text(protocol::envelope("AUTH_OK", session, json!({"worker_id":"PC01","reconnect_token":if session == "session-1" {json!("reconnect-only")} else {json!(null)},"heartbeat_seconds":5,"stale_seconds":20})).to_string().into())).await.unwrap();
            let register =
                Frame::decode(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
            assert_eq!(register.kind, "REGISTER");
            assert_eq!(register.session_id, session);
            assert_eq!(register.data["models"], json!([]));
            assert_eq!(register.data["runtime_healthy"], false);
            assert_eq!(register.data["capacity"], 1);
            assert!(register.data["disk_free_bytes"].as_u64().is_some());
            assert_eq!(
                secrets::load_token(&server_root.join("config/worker.token"))
                    .unwrap()
                    .as_slice(),
                b"reconnect-only"
            );
            ws.send(Message::Text(
                protocol::envelope(
                    "RECONCILE",
                    session,
                    json!({"attempts":[],"unknown_attempt_action":"cancel"}),
                )
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
            if session == "session-1" {
                let heartbeat = tokio::time::timeout(Duration::from_secs(7), ws.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                let heartbeat = Frame::decode(heartbeat.to_text().unwrap()).unwrap();
                assert_eq!(heartbeat.kind, "HEARTBEAT");
                assert_eq!(heartbeat.data["runtime_healthy"], false);
                assert_eq!(heartbeat.data["loaded_models"], json!([]));
            } else {
                let assignment = protocol::envelope(
                    "JOB_ASSIGN",
                    session,
                    json!({"worker_id":"PC01","job_id":"job-a","attempt_id":"attempt-a","lease_id":"lease-a","model_id":"missing","model_version":"v1","request":{"workload":"text","input":{"messages":[]}},"deadline_at":(chrono::Utc::now()+chrono::Duration::seconds(20)).to_rfc3339(),"lease_seconds":20,"lease_expires_at":(chrono::Utc::now()+chrono::Duration::seconds(20)).to_rfc3339()}),
                );
                ws.send(Message::Text(assignment.to_string().into()))
                    .await
                    .unwrap();
                let rejection =
                    Frame::decode(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
                assert_eq!(rejection.kind, "JOB_REJECT");
                assert_eq!(rejection.data["seq"], 1);
                ws.send(Message::Text(assignment.to_string().into()))
                    .await
                    .unwrap();
                assert!(
                    tokio::time::timeout(Duration::from_millis(150), ws.next())
                        .await
                        .is_err()
                );
                stop.cancel();
            }
            let _ = ws.close(None).await;
        }
    });
    tokio::time::timeout(
        Duration::from_secs(20),
        connection::run_loopback_test(config, &url, shutdown),
    )
    .await
    .unwrap()
    .unwrap();
    server.await.unwrap();
    let mut journal = Journal::open(&root.join("state/operations.sqlite")).unwrap();
    let identity = AttemptIdentity {
        job_id: "job-a".into(),
        attempt_id: "attempt-a".into(),
        lease_id: "lease-a".into(),
        session_id: "different-session".into(),
    };
    assert!(journal.begin_attempt(&identity, &json!({})).is_err());
    assert!(
        connection::run_loopback_test(
            WorkerConfig::new("PC01", "wss://master.example/ws", root.clone()).unwrap(),
            "ws://example.com/ws",
            CancellationToken::new()
        )
        .await
        .is_err()
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn live_worker_reports_monotonic_timing_separately_from_completion_result() {
    use futures_util::{SinkExt, StreamExt};
    use ninerouter::worker::{connection, secrets};
    use std::time::Duration;
    use tokio_tungstenite::tungstenite::Message;
    use tokio_util::sync::CancellationToken;
    let _environment = ENVIRONMENT.lock().await;
    let fixture = fixture::Fixture::new("stream").await;
    secrets::store_token(
        &fixture.root.join("config/worker.token"),
        b"timing-fixture-credential",
    )
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws/v1/workers", listener.local_addr().unwrap());
    let shutdown = CancellationToken::new();
    let stop = shutdown.clone();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
        let auth = Frame::decode(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(auth.kind, "AUTH");
        ws.send(Message::Text(protocol::envelope("AUTH_OK", "timing-session", json!({"worker_id":"PC01","reconnect_token":null,"heartbeat_seconds":5,"stale_seconds":20})).to_string().into())).await.unwrap();
        let register = Frame::decode(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(register.kind, "REGISTER");
        assert!(register.data["hostname"].as_str().is_some());
        assert_eq!(register.data["os_info"], std::env::consts::OS);
        assert!(register.data["telemetry"].is_object());
        ws.send(Message::Text(
            protocol::envelope(
                "RECONCILE",
                "timing-session",
                json!({"attempts":[],"unknown_attempt_action":"cancel"}),
            )
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
        let heartbeat =
            Frame::decode(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(heartbeat.kind, "HEARTBEAT");
        assert_eq!(heartbeat.data["runtime_healthy"], true);
        assert_eq!(heartbeat.data["os_info"], std::env::consts::OS);
        ws.send(Message::Text(protocol::envelope("JOB_ASSIGN", "timing-session", json!({"worker_id":"PC01","job_id":"timing-job","attempt_id":"timing-attempt","lease_id":"timing-lease","model_id":"tree","model_version":"v1","request":{"workload":"text","input":{"messages":[{"role":"user","content":"hello"}],"max_tokens":10}},"deadline_at":(chrono::Utc::now()+chrono::Duration::seconds(20)).to_rfc3339(),"lease_seconds":20,"lease_expires_at":(chrono::Utc::now()+chrono::Duration::seconds(20)).to_rfc3339()})).to_string().into())).await.unwrap();
        let mut seq = 0;
        let mut saw_tokens = false;
        loop {
            let frame =
                Frame::decode(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
            if frame.kind == "HEARTBEAT" {
                continue;
            }
            seq += 1;
            assert_eq!(frame.data["seq"], seq);
            assert_eq!(frame.data["attempt_id"], "timing-attempt");
            match frame.kind.as_str() {
                "JOB_ACCEPT" => assert_eq!(seq, 1),
                "TOKEN_BATCH" => saw_tokens = true,
                "JOB_COMPLETE" => {
                    assert!(saw_tokens);
                    assert_eq!(frame.data["timing"]["completion_tokens"], 2);
                    assert!(frame.data["timing"]["load_ms"].is_u64());
                    assert!(frame.data["timing"]["inference_ms"].is_u64());
                    assert!(frame.data["timing"]["first_token_ms"].is_u64());
                    assert!(frame.data["result"].get("_forest_timing").is_none());
                    assert_eq!(
                        frame.data["result"]["choices"][0]["message"]["content"],
                        "🌲"
                    );
                    println!(
                        "NATIVE_MEASUREMENTS source=real_native_worker_loopback_runtime timing={}",
                        frame.data["timing"]
                    );
                    stop.cancel();
                    break;
                }
                other => panic!("unexpected frame {other}"),
            }
        }
    });
    tokio::time::timeout(
        Duration::from_secs(20),
        connection::run_loopback_test(fixture.config.clone(), &url, shutdown),
    )
    .await
    .unwrap()
    .unwrap();
    server.await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn telemetry_command_failure_and_timeout_remain_unavailable() {
    let _environment = ENVIRONMENT.lock().await;
    let root = scratch("gpu-failure");
    let executable = root.join("gpu");
    for script in [
        "#!/bin/sh\nexit 1\n",
        "#!/bin/sh\nexec /bin/sleep 30\n",
        "#!/bin/sh\nprintf 'malformed'\n",
    ] {
        std::fs::write(&executable, script).unwrap();
        fixture::set_mode(&executable, 0o700);
        assert!(telemetry::query_gpu(&executable).await.is_err());
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn runtime_reprobes_model_switch_and_marks_failed_idle_health_unhealthy() {
    use ninerouter::worker::runtime::Runtime;
    use std::sync::{Arc, atomic::AtomicBool};
    let _environment = ENVIRONMENT.lock().await;
    let mut fixture = fixture::Fixture::new("stream").await;
    std::fs::copy(
        fixture.root.join("models/tree.gguf"),
        fixture.root.join("models/tree2.gguf"),
    )
    .unwrap();
    let mut second = fixture.config.llama.as_ref().unwrap().models[0].clone();
    second.model_id = "tree-two".into();
    second.file = "models/tree2.gguf".into();
    fixture.config.llama.as_mut().unwrap().models.push(second);
    let mut runtime = Runtime::new(fixture.config.clone(), Arc::new(AtomicBool::new(false)))
        .await
        .unwrap();
    let loaded = runtime.loaded_models();
    assert_eq!(*loaded.borrow(), json!([]));
    runtime.prepare("tree", "v1").await.unwrap();
    assert_eq!(loaded.borrow().as_array().unwrap().len(), 1);
    assert_eq!(loaded.borrow()[0]["model_id"], "tree");
    let old: i32 = fixture::wait_file(&fixture.root.join("runtime.pid"))
        .await
        .parse()
        .unwrap();
    runtime.prepare("tree-two", "v1").await.unwrap();
    fixture::assert_process_stopped(old).await;
    assert_eq!(runtime.inventory()[1]["is_loaded"], true);
    assert_eq!(runtime.inventory()[0]["is_loaded"], false);
    assert_eq!(loaded.borrow().as_array().unwrap().len(), 1);
    assert_eq!(loaded.borrow()[0]["model_id"], "tree-two");
    std::fs::write(fixture.root.join("health-failed"), "fail").unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(4), async {
        while runtime.healthy() {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(*loaded.borrow(), json!([]));
    runtime.stop().await;
    assert_eq!(*loaded.borrow(), json!([]));
    std::fs::remove_file(fixture.root.join("health-failed")).unwrap();
    runtime.prepare("tree", "v1").await.unwrap();
    assert_eq!(loaded.borrow()[0]["model_id"], "tree");
    drop(runtime);
    assert_eq!(*loaded.borrow(), json!([]));
}

#[cfg(unix)]
#[tokio::test]
async fn runtime_flushes_incrementally_and_aborts_faults_and_backpressure() {
    use ninerouter::worker::runtime::Runtime;
    use std::sync::{Arc, atomic::AtomicBool};
    use tokio::sync::{mpsc, watch};
    use tokio_util::sync::CancellationToken;
    let _environment = ENVIRONMENT.lock().await;
    for mode in ["pause-stream", "oom", "disk", "runtime-crash", "many"] {
        let fixture = fixture::Fixture::new(mode).await;
        let mut runtime = Runtime::new(fixture.config.clone(), Arc::new(AtomicBool::new(false)))
            .await
            .unwrap();
        runtime.prepare("tree", "v1").await.unwrap();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(8);
        let (_lease, lease_rx) = watch::channel(deadline);
        let (out, mut batches) = mpsc::channel(1);
        let cancel = CancellationToken::new();
        let trigger = cancel.clone();
        let running = tokio::spawn(async move {
            let result = runtime
                .execute(
                    "tree",
                    "v1",
                    json!({"messages":[],"max_tokens":1000}),
                    cancel,
                    lease_rx,
                    deadline,
                    out,
                )
                .await;
            runtime.stop().await;
            result
        });
        let fault_started = tokio::time::Instant::now();
        if mode == "pause-stream" {
            fixture::wait_file(&fixture.root.join("first-event.sent")).await;
            let batch = tokio::time::timeout(std::time::Duration::from_millis(300), batches.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(batch["tokens"][0]["choices"][0]["delta"]["content"], "🌲");
            assert!(!running.is_finished());
            while batches.recv().await.is_some() {}
            assert!(running.await.unwrap().is_ok());
        } else {
            if mode == "many" {
                fixture::wait_file(&fixture.root.join("request.json")).await;
                tokio::time::sleep(std::time::Duration::from_millis(150)).await;
                assert!(!running.is_finished());
                trigger.cancel();
            }
            assert!(
                tokio::time::timeout(std::time::Duration::from_secs(3), running)
                    .await
                    .unwrap()
                    .unwrap()
                    .is_err(),
                "{mode}"
            );
        }
        let pid: i32 = fixture::wait_file(&fixture.root.join("descendant.pid"))
            .await
            .parse()
            .unwrap();
        fixture::assert_process_stopped(pid).await;
        println!(
            "RUNTIME_RESILIENCE mode={mode} execution_and_cleanup_ms={}",
            fault_started.elapsed().as_millis()
        );
    }
}

#[test]
fn reconnect_and_deadline_bounds_are_enforced() {
    use ninerouter::worker::connection::{reconnect_delay, timestamp_deadline};
    use std::time::Duration;
    for failures in [0, 1, 2, 5, 20, u32::MAX] {
        for _ in 0..100 {
            let delay = reconnect_delay(failures);
            assert!((Duration::from_secs(1)..=Duration::from_secs(60)).contains(&delay));
        }
    }
    assert!(
        timestamp_deadline(
            &(chrono::Utc::now() - chrono::Duration::seconds(1)).to_rfc3339(),
            20
        )
        .is_err()
    );
    assert!(
        timestamp_deadline(
            &(chrono::Utc::now() + chrono::Duration::seconds(30)).to_rfc3339(),
            20
        )
        .is_err()
    );
}

#[test]
fn credential_rotation_is_private_durable_and_rejects_invalid_replacements() {
    use ninerouter::worker::secrets;
    let root = scratch("credentials");
    let token = root.join("token");
    secrets::store_token(&token, b"enrollment").unwrap();
    assert!(secrets::replace_token(&token, b"bad\ncredential").is_err());
    assert_eq!(
        secrets::load_token(&token).unwrap().as_slice(),
        b"enrollment"
    );
    secrets::replace_token(&token, b"reconnect").unwrap();
    assert_eq!(
        secrets::load_token(&token).unwrap().as_slice(),
        b"reconnect"
    );
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 1);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn inference_uses_the_exact_verified_model_id_returned_by_runtime() {
    use ninerouter::worker::runtime::Runtime;
    use std::sync::{Arc, atomic::AtomicBool};
    use tokio::sync::{mpsc, watch};
    use tokio_util::sync::CancellationToken;
    let _environment = ENVIRONMENT.lock().await;
    let fixture = fixture::Fixture::new("basename").await;
    let mut runtime = Runtime::new(fixture.config.clone(), Arc::new(AtomicBool::new(false)))
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    let (_lease, lease) = watch::channel(deadline);
    let (output, _batches) = mpsc::channel(32);
    let result = runtime
        .execute(
            "tree",
            "v1",
            json!({"messages":[],"max_tokens":10}),
            CancellationToken::new(),
            lease,
            deadline,
            output,
        )
        .await;
    runtime.stop().await;
    assert!(result.is_ok(), "{result:?}");
}

#[cfg(unix)]
#[tokio::test]
async fn live_attempt_keeps_heartbeats_handles_cancel_and_fences_reconnect() {
    use futures_util::{SinkExt, StreamExt};
    use ninerouter::worker::{connection, secrets};
    use std::time::Duration;
    use tokio_tungstenite::{WebSocketStream, tungstenite::Message};
    use tokio_util::sync::CancellationToken;
    async fn receive(ws: &mut WebSocketStream<tokio::net::TcpStream>) -> Frame {
        Frame::decode(
            tokio::time::timeout(Duration::from_secs(7), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .to_text()
                .unwrap(),
        )
        .unwrap()
    }
    async fn handshake(
        listener: &tokio::net::TcpListener,
        session: &str,
    ) -> (WebSocketStream<tokio::net::TcpStream>, Frame) {
        let (socket, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
        assert_eq!(receive(&mut ws).await.data["token"], "credential");
        ws.send(Message::Text(protocol::envelope("AUTH_OK", session, json!({"worker_id":"PC01","reconnect_token":null,"heartbeat_seconds":5,"stale_seconds":20})).to_string().into())).await.unwrap();
        let register = receive(&mut ws).await;
        assert_eq!(register.kind, "REGISTER");
        assert_eq!(register.data["models"][0]["model_id"], "tree");
        assert_eq!(register.data["models"][0]["runtime_version"], "fixture-1");
        assert_eq!(register.data["models"][0]["verified"], true);
        assert_eq!(register.data["models"][0]["is_loaded"], false);
        ws.send(Message::Text(
            protocol::envelope(
                "RECONCILE",
                session,
                json!({"attempts":[],"unknown_attempt_action":"cancel"}),
            )
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
        (ws, register)
    }
    let _environment = ENVIRONMENT.lock().await;
    let fixture = fixture::Fixture::new("hang").await;
    secrets::store_token(&fixture.root.join("config/worker.token"), b"credential").unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws/v1/workers", listener.local_addr().unwrap());
    let shutdown = CancellationToken::new();
    let stop = shutdown.clone();
    let root = fixture.root.clone();
    let server = tokio::spawn(async move {
        let (mut ws, _) = handshake(&listener, "session-1").await;
        let heartbeat = receive(&mut ws).await;
        assert_eq!(heartbeat.kind, "HEARTBEAT");
        assert_eq!(heartbeat.data["runtime_healthy"], true);
        assert_eq!(
            heartbeat.data["loaded_models"],
            json!([{"model_id":"tree","version":"v1","manifest_sha256":"a".repeat(64),"runtime_version":"fixture-1","verified":true,"is_loaded":true}])
        );
        ws.send(Message::Text(
            protocol::envelope("LEASE_RENEW", "session-1", json!({"leases":[]}))
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
        let assignment = |attempt: &str| {
            protocol::envelope(
                "JOB_ASSIGN",
                "session-1",
                json!({"worker_id":"PC01","job_id":attempt,"attempt_id":attempt,"lease_id":attempt,"model_id":"tree","model_version":"v1","request":{"workload":"text","input":{"messages":[],"max_tokens":10}},"deadline_at":(chrono::Utc::now()+chrono::Duration::seconds(45)).to_rfc3339(),"lease_seconds":20,"lease_expires_at":(chrono::Utc::now()+chrono::Duration::seconds(20)).to_rfc3339()}),
            )
        };
        let first = assignment("attempt-1");
        ws.send(Message::Text(first.to_string().into()))
            .await
            .unwrap();
        let accepted = receive(&mut ws).await;
        assert_eq!(accepted.kind, "JOB_ACCEPT");
        assert_eq!(accepted.data["seq"], 1);
        fixture::wait_file(&root.join("request.started")).await;
        let heartbeat = receive(&mut ws).await;
        assert_eq!(heartbeat.kind, "HEARTBEAT");
        assert_eq!(heartbeat.data["runtime_healthy"], true);
        assert_eq!(heartbeat.data["loaded_models"][0]["model_id"], "tree");
        ws.send(Message::Text(protocol::envelope("LEASE_RENEW", "session-1", json!({"leases":[{"attempt_id":"attempt-1","lease_id":"attempt-1","expires_at":(chrono::Utc::now()+chrono::Duration::seconds(20)).to_rfc3339()}]})).to_string().into())).await.unwrap();
        ws.send(Message::Text(
            protocol::envelope(
                "JOB_CANCEL",
                "session-1",
                json!({"job_id":"attempt-1","attempt_id":"attempt-1","lease_id":"attempt-1"}),
            )
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
        let failed = receive(&mut ws).await;
        assert_eq!(failed.kind, "JOB_FAILED");
        assert_eq!(failed.data["cancelled"], true);
        assert_eq!(failed.data["seq"], 2);
        assert_eq!(failed.session_id, "session-1");
        assert_eq!(failed.data["job_id"], "attempt-1");
        assert_eq!(failed.data["attempt_id"], "attempt-1");
        assert_eq!(failed.data["lease_id"], "attempt-1");
        let descendant: i32 = fixture::wait_file(&root.join("descendant.pid"))
            .await
            .parse()
            .unwrap();
        fixture::assert_process_stopped(descendant).await;
        ws.send(Message::Text(
            protocol::envelope(
                "JOB_CANCEL",
                "session-1",
                json!({"job_id":"attempt-1","attempt_id":"attempt-1","lease_id":"attempt-1"}),
            )
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
        ws.send(Message::Text(first.to_string().into()))
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(150), ws.next())
                .await
                .is_err()
        );
        let recovered = receive(&mut ws).await;
        assert_eq!(
            recovered.kind, "HEARTBEAT",
            "cancelled attempt must not emit stale output or a second cancellation acknowledgement"
        );
        assert_eq!(
            recovered.data["runtime_healthy"], true,
            "cancelled runtime must be reprobed before readmission"
        );
        assert_eq!(recovered.data["loaded_models"][0]["model_id"], "tree");
        ws.send(Message::Text(
            protocol::envelope("LEASE_RENEW", "session-1", json!({"leases":[]}))
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
        std::fs::remove_file(root.join("request.started")).unwrap();
        ws.send(Message::Text(assignment("attempt-2").to_string().into()))
            .await
            .unwrap();
        assert_eq!(receive(&mut ws).await.kind, "JOB_ACCEPT");
        fixture::wait_file(&root.join("request.started")).await;
        let descendant: i32 = fixture::wait_file(&root.join("descendant.pid"))
            .await
            .parse()
            .unwrap();
        drop(ws);
        let (mut ws, register) = handshake(&listener, "session-2").await;
        fixture::assert_process_stopped(descendant).await;
        assert!(
            register.data["active_attempts"]
                .as_array()
                .unwrap()
                .iter()
                .any(|attempt| attempt["attempt_id"] == "attempt-2"
                    && attempt["session_id"] == "session-1"
                    && attempt["state"] == "interrupted")
        );
        std::fs::remove_file(root.join("request.started")).unwrap();
        ws.send(Message::Text(protocol::envelope("RECONCILE", "session-2", json!({"unknown_attempt_action":"cancel","attempts":[{"job_id":"attempt-2","attempt_id":"attempt-2","lease_id":"attempt-2","action":"continue"}]})).to_string().into())).await.unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(!root.join("request.started").exists());
        ws.send(Message::Text(
            protocol::envelope("DRAIN", "session-2", json!({"operation_id":"unsigned"}))
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
        let closed = tokio::time::timeout(Duration::from_secs(3), ws.next())
            .await
            .unwrap();
        assert!(
            closed.is_none()
                || closed
                    .is_some_and(|frame| frame.is_err() || matches!(frame, Ok(Message::Close(_))))
        );
        stop.cancel();
    });
    tokio::time::timeout(
        Duration::from_secs(35),
        connection::run_loopback_test(fixture.config.clone(), &url, shutdown),
    )
    .await
    .unwrap()
    .unwrap();
    server.await.unwrap();
}
