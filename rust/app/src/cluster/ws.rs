use super::{
    Cluster,
    api::failure,
    diagnostics::{SessionEnd, SessionLog},
    protocol::{self, Frame, MAX_FRAME_BYTES},
};
use axum::{
    Extension,
    extract::{
        WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::{HeaderMap, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

pub async fn upgrade(
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
    uri: Uri,
    ws: WebSocketUpgrade,
) -> Response {
    if !cluster.is_ready() {
        return failure(
            StatusCode::SERVICE_UNAVAILABLE,
            "cluster unavailable or recovering",
        );
    }
    if headers.contains_key("origin") || uri.query().is_some() {
        return failure(
            StatusCode::BAD_REQUEST,
            "worker sockets prohibit Origin and query strings",
        );
    }
    let token = headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(str::to_owned);
    let worker = headers
        .get("x-worker-id")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    if headers.contains_key("authorization") && (token.is_none() || worker.is_none()) {
        return failure(StatusCode::UNAUTHORIZED, "invalid worker authorization");
    }
    if let (Some(token), Some(worker)) = (token, worker) {
        match cluster.connect_worker(&worker, &token).await {
            Ok(auth) => ws
                .max_message_size(MAX_FRAME_BYTES)
                .max_frame_size(MAX_FRAME_BYTES)
                .on_upgrade(move |socket| run(socket, cluster, Some((worker, auth))))
                .into_response(),
            Err(_) => failure(StatusCode::UNAUTHORIZED, "invalid worker credential"),
        }
    } else {
        ws.max_message_size(MAX_FRAME_BYTES)
            .max_frame_size(MAX_FRAME_BYTES)
            .on_upgrade(move |socket| run(socket, cluster, None))
            .into_response()
    }
}

async fn run(
    mut socket: WebSocket,
    cluster: Arc<Cluster>,
    authenticated: Option<(String, super::store::WorkerAuth)>,
) {
    let mut record = SessionLog::new("master");
    let authenticated = match authenticated {
        Some(auth) => auth,
        None => {
            let text = match tokio::time::timeout(Duration::from_secs(5), socket.recv()).await {
                Err(_) => {
                    record.reason = SessionEnd::AuthenticationTimeout;
                    return;
                }
                Ok(None) => {
                    record.reason = SessionEnd::RemoteEof;
                    return;
                }
                Ok(Some(Err(_))) => {
                    record.reason = SessionEnd::TransportFailure;
                    return;
                }
                Ok(Some(Ok(Message::Close(_)))) => {
                    record.reason = SessionEnd::RemoteClose;
                    return;
                }
                Ok(Some(Ok(Message::Text(text)))) => text,
                _ => {
                    record.reason = SessionEnd::UnsupportedFrame;
                    return;
                }
            };
            let Ok(frame) = Frame::decode(&text) else {
                record.reason = SessionEnd::MalformedFrame;
                return;
            };
            record.reason = SessionEnd::AuthenticationRejected;
            if frame.kind != "AUTH" || !frame.session_id.is_empty() {
                return;
            }
            let (Some(worker), Some(token)) = (
                frame.data["worker_id"].as_str(),
                frame.data["token"].as_str(),
            ) else {
                return;
            };
            match cluster.connect_worker(worker, token).await {
                Ok(auth) => (worker.to_owned(), auth),
                Err(error) => {
                    if error.is::<tokio_postgres::Error>() {
                        record.reason = SessionEnd::DatabaseFailure;
                    }
                    return;
                }
            }
        }
    };
    let (worker, auth) = authenticated;
    let session = auth.session_id;
    record.worker = Some(worker.clone());
    record.session = Some(session.clone());
    record.reason = SessionEnd::LocalShutdown;
    let (sender, mut receiver) = tokio::sync::mpsc::channel::<Value>(super::OUTBOUND_CAPACITY);
    if let Err(error) = cluster.attach_transport(&worker, &session, sender).await {
        record.reason = application_exit(&error, &cluster);
        record.disconnect_persistence_failed = cluster.disconnect(&worker, &session).await.is_err();
        return;
    }
    let welcome = protocol::envelope(
        "AUTH_OK",
        &session,
        json!({"worker_id":worker,"reconnect_token":auth.reconnect_token,"heartbeat_seconds":5,"stale_seconds":20}),
    );
    if !matches!(
        tokio::time::timeout(
            Duration::from_secs(5),
            socket.send(Message::Text(welcome.to_string().into()))
        )
        .await,
        Ok(Ok(()))
    ) {
        record.reason = SessionEnd::SendFailure;
        cluster
            .transports
            .remove_if(&worker, |_, entry| entry.0 == session);
        record.disconnect_persistence_failed = cluster.disconnect(&worker, &session).await.is_err();
        return;
    }
    let (mut sink, mut source) = socket.split();
    let mut registered = false;
    let registered_by = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut heartbeat_by = tokio::time::Instant::now() + Duration::from_secs(20);
    let reason = loop {
        let timeout = if registered {
            heartbeat_by
        } else {
            registered_by
        };
        tokio::select! {
            _ = tokio::time::sleep_until(timeout) => break if registered { SessionEnd::HeartbeatTimeout } else { SessionEnd::RegistrationTimeout },
            outgoing = receiver.recv() => {
                let Some(frame) = outgoing else {
                    break if cluster.is_ready() { SessionEnd::ChannelClosed } else { SessionEnd::MasterRecovery };
                };
                if !cluster.transport_is_current(&worker, &session) { break SessionEnd::StaleFrame; }
                if !matches!(tokio::time::timeout(Duration::from_secs(5), sink.send(Message::Text(frame.to_string().into()))).await, Ok(Ok(()))) {
                    break SessionEnd::SendFailure;
                }
            }
            incoming = source.next() => {
                if !cluster.transport_is_current(&worker, &session) {
                    break if cluster.is_ready() { SessionEnd::StaleFrame } else { SessionEnd::MasterRecovery };
                }
                let text = match incoming {
                    Some(Ok(Message::Text(text))) => text,
                    Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => continue,
                    Some(Ok(Message::Close(_))) => break SessionEnd::RemoteClose,
                    Some(Ok(_)) => break SessionEnd::UnsupportedFrame,
                    Some(Err(_)) => break SessionEnd::TransportFailure,
                    None => break SessionEnd::RemoteEof,
                };
                let Ok(frame) = Frame::decode(&text) else { break SessionEnd::MalformedFrame; };
                if frame.session_id != session { break SessionEnd::StaleFrame; }
                let response = match frame.kind.as_str() {
                    "REGISTER" => match cluster.register(&worker, &session, &frame.data).await {
                        Ok(reconcile) => { registered = true; heartbeat_by = tokio::time::Instant::now() + Duration::from_secs(20); Ok(Some(reconcile)) }
                        Err(error) => Err(error),
                    },
                    "HEARTBEAT" if registered => match cluster.heartbeat(&worker, &session, &frame.data).await {
                        Ok(renew) => { heartbeat_by = tokio::time::Instant::now() + Duration::from_secs(20); Ok(Some(renew)) }
                        Err(error) => Err(error),
                    },
                    "JOB_ACCEPT" | "JOB_REJECT" | "TOKEN_BATCH" | "JOB_PROGRESS" | "JOB_COMPLETE" | "JOB_FAILED" if registered => cluster.apply_frame(&worker, &frame).await.map(|_| None),
                    "OP_PROGRESS" | "OP_RESULT" if registered => cluster.apply_operation_frame(&worker, &frame).await.map(|_| None),
                    _ => break SessionEnd::ApplicationRejected,
                };
                match response {
                    Ok(Some(frame)) => if !matches!(tokio::time::timeout(Duration::from_secs(5), sink.send(Message::Text(frame.to_string().into()))).await, Ok(Ok(()))) { break SessionEnd::SendFailure; },
                    Ok(None) => (),
                    Err(error) => break application_exit(&error, &cluster),
                }
            }
        }
    };
    record.reason = reason;
    let _ = tokio::time::timeout(Duration::from_secs(1), sink.send(Message::Close(None))).await;
    cluster
        .transports
        .remove_if(&worker, |_, entry| entry.0 == session);
    record.disconnect_persistence_failed = cluster.disconnect(&worker, &session).await.is_err();
}

fn application_exit(error: &anyhow::Error, cluster: &Cluster) -> SessionEnd {
    if error.is::<tokio_postgres::Error>() {
        SessionEnd::DatabaseFailure
    } else if !cluster.is_ready() {
        SessionEnd::MasterRecovery
    } else {
        SessionEnd::ApplicationRejected
    }
}
