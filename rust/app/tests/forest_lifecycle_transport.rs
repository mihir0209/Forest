use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::{SinkExt, StreamExt};
use ninerouter::{
    cluster::{
        protocol,
        signing::{Action, Operation, SignedOperation, SigningService},
    },
    worker::{
        config::WorkerConfig, connection::run_loopback_test, journal::Journal,
        operations::active_models, process::InstanceLock, secrets,
    },
};
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Duration};
use tokio_util::sync::CancellationToken;
type Socket = tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>;

async fn read(socket: &mut Socket) -> Value {
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            match socket.next().await.unwrap().unwrap() {
                tokio_tungstenite::tungstenite::Message::Text(text) => {
                    return serde_json::from_str(&text).unwrap();
                }
                _ => continue,
            }
        }
    })
    .await
    .unwrap()
}

async fn send(socket: &mut Socket, kind: &str, session: &str, data: Value) {
    socket
        .send(tokio_tungstenite::tungstenite::Message::Text(
            protocol::envelope(kind, session, data).to_string().into(),
        ))
        .await
        .unwrap();
}

async fn handshake(listener: &tokio::net::TcpListener, token: &str) -> (Socket, String) {
    let (socket, _) = tokio::time::timeout(Duration::from_secs(8), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut socket = tokio_tungstenite::accept_async(socket).await.unwrap();
    let auth = read(&mut socket).await;
    assert_eq!(auth["type"], "AUTH");
    assert_eq!(auth["token"], token);
    let session = protocol::identifier();
    send(
        &mut socket,
        "AUTH_OK",
        &session,
        json!({"worker_id":"PC01","heartbeat_seconds":5,"stale_seconds":20}),
    )
    .await;
    assert_eq!(read(&mut socket).await["type"], "REGISTER");
    send(
        &mut socket,
        "RECONCILE",
        &session,
        json!({"attempts":[],"unknown_attempt_action":"cancel"}),
    )
    .await;
    (socket, session)
}

fn signed(service: &SigningService, action: Action) -> SignedOperation {
    let now = chrono::Utc::now().timestamp();
    service
        .sign(Operation {
            operation_id: protocol::identifier(),
            target_worker_id: "PC01".into(),
            action,
            manifest_sha256: String::new(),
            issued_at: now,
            expires_at: now + 600,
            nonce: protocol::identifier(),
            model_id: None,
            version: None,
            manifest: None,
            sources: BTreeMap::new(),
            command: None,
        transfer: None,
        })
        .unwrap()
}

async fn result(socket: &mut Socket, session: &str, operation: &SignedOperation) -> Vec<Value> {
    let mut events = Vec::new();
    loop {
        let frame = read(socket).await;
        assert_eq!(frame["session_id"], session);
        match frame["type"].as_str().unwrap() {
            "REGISTER" => {
                send(
                    socket,
                    "RECONCILE",
                    session,
                    json!({"attempts":[],"unknown_attempt_action":"cancel"}),
                )
                .await
            }
            "HEARTBEAT" => send(socket, "LEASE_RENEW", session, json!({"leases":[]})).await,
            "OP_PROGRESS" | "OP_RESULT" => {
                assert_eq!(frame["operation_id"], operation.operation.operation_id);
                let terminal = frame["type"] == "OP_RESULT";
                events.push(frame);
                if terminal {
                    return events;
                }
            }
            unexpected => panic!("unexpected native worker event: {unexpected}"),
        }
    }
}

#[tokio::test]
async fn native_signed_transport_replays_durably_and_restart_reloads_config_credentials_without_overlap()
 {
    let root = std::env::temp_dir().join(format!(
        "forest-signed-transport-{}",
        protocol::identifier()
    ));
    let mut config =
        WorkerConfig::new("PC01", "wss://master.test/ws/v1/workers", root.clone()).unwrap();
    config.create_layout().unwrap();
    let document = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    let key = Ed25519KeyPair::from_pkcs8(document.as_ref()).unwrap();
    std::fs::write(
        root.join("config/deployment-public.pem"),
        STANDARD.encode(key.public_key().as_ref()),
    )
    .unwrap();
    std::fs::write(
        root.join("config/worker.json"),
        serde_json::to_vec(&config).unwrap(),
    )
    .unwrap();
    secrets::store_token(&root.join("config/worker.token"), b"old-test-token").unwrap();
    let service =
        SigningService::new(Some(&STANDARD.encode(document.as_ref())), None, vec![]).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws/v1/workers", listener.local_addr().unwrap());
    let shutdown = CancellationToken::new();
    let worker_config = config.clone();
    let worker_url = url.clone();
    let worker_shutdown = shutdown.clone();
    let worker = tokio::spawn(async move {
        run_loopback_test(worker_config, &worker_url, worker_shutdown).await
    });
    let (mut socket, session) = handshake(&listener, "old-test-token").await;
    assert!(InstanceLock::acquire(&root).is_err());
    let drain = signed(&service, Action::Drain);
    send(
        &mut socket,
        "MODEL_OPERATION",
        &session,
        json!({"signed":drain}),
    )
    .await;
    let first = result(&mut socket, &session, &drain).await;
    assert_eq!(first.len(), 2);
    assert_eq!(first[0]["seq"], 1);
    assert_eq!(first[1]["seq"], 2);
    assert_eq!(first[1]["success"], true);
    assert!(active_models(&config).unwrap().drained);
    send(
        &mut socket,
        "MODEL_OPERATION",
        &session,
        json!({"signed":drain}),
    )
    .await;
    let replay = result(&mut socket, &session, &drain).await;
    assert_eq!(replay.len(), 2);
    assert_eq!(replay[1]["seq"], 2);
    let resume = signed(&service, Action::Resume);
    send(
        &mut socket,
        "MODEL_OPERATION",
        &session,
        json!({"signed":resume}),
    )
    .await;
    assert_eq!(
        result(&mut socket, &session, &resume).await.last().unwrap()["success"],
        true
    );
    assert!(!active_models(&config).unwrap().drained);
    config.runtime_templates.max_context = 8192;
    std::fs::write(
        root.join("config/worker.json"),
        serde_json::to_vec(&config).unwrap(),
    )
    .unwrap();
    secrets::replace_token(&root.join("config/worker.token"), b"new-test-token").unwrap();
    let restart = signed(&service, Action::RestartAgent);
    send(
        &mut socket,
        "MODEL_OPERATION",
        &session,
        json!({"signed":restart}),
    )
    .await;
    // The old session may close before even its accepted progress is written.
    // It must never carry a success terminal for this restart intent.
    tokio::time::timeout(Duration::from_secs(8), async {
        while let Some(frame) = socket.next().await {
            let Ok(tokio_tungstenite::tungstenite::Message::Text(text)) = frame else {
                break;
            };
            let frame: Value = serde_json::from_str(&text).unwrap();
            assert_ne!(frame["type"], "OP_RESULT");
        }
    })
    .await
    .unwrap();
    let (mut new_socket, new_session) = handshake(&listener, "new-test-token").await;
    assert_ne!(session, new_session);
    assert!(InstanceLock::acquire(&root).is_err());
    let journal = Journal::open(&root.join("state/operations.sqlite")).unwrap();
    assert_eq!(
        journal.pending_restart().unwrap().as_deref(),
        Some(restart.operation.operation_id.as_str())
    );
    assert!(
        journal
            .operation_events(&restart.operation.operation_id, 0)
            .unwrap()
            .iter()
            .all(|event| event["event_type"] != "OP_RESULT")
    );
    // Only replacement-session redispatch completes after reconciliation.
    send(
        &mut new_socket,
        "MODEL_OPERATION",
        &new_session,
        json!({"signed":restart}),
    )
    .await;
    let restarted = result(&mut new_socket, &new_session, &restart).await;
    assert_eq!(
        restarted
            .iter()
            .map(|event| event["seq"].as_i64().unwrap())
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(
        restarted.last().unwrap()["result"]["restart_mode"],
        "worker_subsystem"
    );
    assert_eq!(
        restarted.last().unwrap()["result"]["os_process_restarted"],
        false
    );
    assert!(journal.pending_restart().unwrap().is_none());
    // Lose the terminal receipt/connection. The durable success must replay,
    // without another config reload; invalid disk config is not consumed again.
    std::fs::write(root.join("config/worker.json"), b"invalid replacement JSON").unwrap();
    drop(new_socket);
    let (mut new_socket, third_session) = handshake(&listener, "new-test-token").await;
    assert_ne!(third_session, new_session);
    let new_session = third_session;
    send(
        &mut new_socket,
        "MODEL_OPERATION",
        &new_session,
        json!({"signed":restart}),
    )
    .await;
    let replay = result(&mut new_socket, &new_session, &restart).await;
    assert_eq!(replay.len(), 2);
    assert_eq!(replay.last().unwrap()["seq"], 2);
    let status = signed(&service, Action::GetStatus);
    send(
        &mut new_socket,
        "MODEL_OPERATION",
        &new_session,
        json!({"signed":status}),
    )
    .await;
    assert_eq!(
        result(&mut new_socket, &new_session, &status)
            .await
            .last()
            .unwrap()["result"]["runtime_context_limit"],
        8192
    );
    let journal = Journal::open(&root.join("state/operations.sqlite")).unwrap();
    assert_eq!(
        journal
            .operation_events(&restart.operation.operation_id, 0)
            .unwrap()
            .len(),
        2
    );
    send(&mut new_socket, "DRAIN", &new_session, json!({})).await;
    let (mut third, third_session) = handshake(&listener, "new-test-token").await;
    assert_ne!(new_session, third_session);
    assert!(!active_models(&config).unwrap().drained);
    shutdown.cancel();
    let _ = third.close(None).await;
    tokio::time::timeout(Duration::from_secs(4), worker)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(InstanceLock::acquire(&root).is_ok());
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn interrupted_restart_intent_resumes_without_old_terminal_receipt_and_bad_reload_fails_honestly()
 {
    for invalid in [false, true] {
        let root =
            std::env::temp_dir().join(format!("forest-restart-loss-{}", protocol::identifier()));
        let config =
            WorkerConfig::new("PC01", "wss://master.test/ws/v1/workers", root.clone()).unwrap();
        config.create_layout().unwrap();
        let document = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
        let key = Ed25519KeyPair::from_pkcs8(document.as_ref()).unwrap();
        std::fs::write(
            root.join("config/deployment-public.pem"),
            STANDARD.encode(key.public_key().as_ref()),
        )
        .unwrap();
        secrets::store_token(&root.join("config/worker.token"), b"restart-loss-token").unwrap();
        let service =
            SigningService::new(Some(&STANDARD.encode(document.as_ref())), None, vec![]).unwrap();
        let restart = signed(&service, Action::RestartAgent);
        // Reproduce a killed subsystem after intent commit, with no terminal
        // outbox write/receipt. Restarting the host must discover this intent.
        let mut journal = Journal::open(&root.join("state/operations.sqlite")).unwrap();
        journal
            .begin(
                &restart.operation.operation_id,
                &restart.operation.nonce,
                &ninerouter::cluster::signing::sha256(
                    &ninerouter::cluster::signing::canonical(&restart.operation).unwrap(),
                ),
            )
            .unwrap();
        journal
            .transition(
                &restart.operation.operation_id,
                ninerouter::worker::journal::OperationState::Running,
                None,
            )
            .unwrap();
        journal
            .operation_event(
                &restart.operation.operation_id,
                "OP_PROGRESS",
                json!({"stage":"accepted","bytes_downloaded":0}),
                None,
            )
            .unwrap();
        journal
            .request_restart(&restart.operation.operation_id)
            .unwrap();
        let mut replacement = config.clone();
        replacement.runtime_templates.max_context = 16384;
        std::fs::write(
            root.join("config/worker.json"),
            if invalid {
                b"malformed config".to_vec()
            } else {
                serde_json::to_vec(&replacement).unwrap()
            },
        )
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/ws/v1/workers", listener.local_addr().unwrap());
        let shutdown = CancellationToken::new();
        let worker_shutdown = shutdown.clone();
        let worker_config = config.clone();
        let worker_url = url.clone();
        let worker = tokio::spawn(async move {
            run_loopback_test(worker_config, &worker_url, worker_shutdown).await
        });
        if invalid {
            assert!(
                tokio::time::timeout(Duration::from_secs(3), worker)
                    .await
                    .unwrap()
                    .unwrap()
                    .is_err()
            );
            let record = journal
                .get(&restart.operation.operation_id)
                .unwrap()
                .unwrap();
            assert_eq!(
                record.state,
                ninerouter::worker::journal::OperationState::Failed
            );
            let events = journal
                .operation_events(&restart.operation.operation_id, 0)
                .unwrap();
            assert_eq!(events.len(), 2);
            assert_eq!(events[1]["success"], false);
            assert_eq!(events[1]["error_code"], "restart_reload_failed");
            assert!(journal.pending_restart().unwrap().is_none());
            assert!(InstanceLock::acquire(&root).is_ok());
            // Once the operator repairs configuration, the next connection
            // reports the durable failure instead of claiming a later success.
            std::fs::write(
                root.join("config/worker.json"),
                serde_json::to_vec(&replacement).unwrap(),
            )
            .unwrap();
            let worker_shutdown = shutdown.clone();
            let recovery =
                tokio::spawn(
                    async move { run_loopback_test(replacement, &url, worker_shutdown).await },
                );
            let (mut socket, session) = handshake(&listener, "restart-loss-token").await;
            send(
                &mut socket,
                "MODEL_OPERATION",
                &session,
                json!({"signed":restart}),
            )
            .await;
            let replay = result(&mut socket, &session, &restart).await;
            assert_eq!(replay.len(), 2);
            assert_eq!(replay[1]["success"], false);
            assert_eq!(replay[1]["error_code"], "restart_reload_failed");
            shutdown.cancel();
            let _ = socket.close(None).await;
            tokio::time::timeout(Duration::from_secs(4), recovery)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        } else {
            let (mut socket, session) = handshake(&listener, "restart-loss-token").await;
            assert_eq!(
                journal
                    .get(&restart.operation.operation_id)
                    .unwrap()
                    .unwrap()
                    .state,
                ninerouter::worker::journal::OperationState::Interrupted
            );
            // Even after fresh handshake/reconcile, success awaits current
            // session redispatch so master operation fencing remains intact.
            assert_eq!(
                journal
                    .operation_events(&restart.operation.operation_id, 0)
                    .unwrap()
                    .len(),
                1
            );
            send(
                &mut socket,
                "MODEL_OPERATION",
                &session,
                json!({"signed":restart}),
            )
            .await;
            let events = result(&mut socket, &session, &restart).await;
            assert_eq!(
                events
                    .iter()
                    .map(|event| event["seq"].as_i64().unwrap())
                    .collect::<Vec<_>>(),
                vec![1, 2]
            );
            assert_eq!(events[1]["success"], true);
            let status = signed(&service, Action::GetStatus);
            send(
                &mut socket,
                "MODEL_OPERATION",
                &session,
                json!({"signed":status}),
            )
            .await;
            assert_eq!(
                result(&mut socket, &session, &status).await.last().unwrap()["result"]["runtime_context_limit"],
                16384
            );
            shutdown.cancel();
            let _ = socket.close(None).await;
            tokio::time::timeout(Duration::from_secs(4), worker)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        }
        drop(journal);
        std::fs::remove_dir_all(root).unwrap();
    }
}
