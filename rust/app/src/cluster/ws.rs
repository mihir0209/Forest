use super::{
    Cluster,
    api::failure,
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
    let authenticated = match authenticated {
        Some(auth) => auth,
        None => {
            let frame = match tokio::time::timeout(Duration::from_secs(5), socket.recv()).await {
                Ok(Some(Ok(Message::Text(text)))) => Frame::decode(&text),
                _ => return,
            };
            let Ok(frame) = frame else { return };
            if frame.kind != "AUTH" || !frame.session_id.is_empty() {
                return;
            }
            let Some(worker) = frame.data["worker_id"].as_str() else {
                return;
            };
            let Some(token) = frame.data["token"].as_str() else {
                return;
            };
            match cluster.connect_worker(worker, token).await {
                Ok(auth) => (worker.to_owned(), auth),
                Err(_) => return,
            }
        }
    };
    let (worker, auth) = authenticated;
    let session = auth.session_id;
    let (sender, mut receiver) = tokio::sync::mpsc::channel::<Value>(super::OUTBOUND_CAPACITY);
    if cluster
        .attach_transport(&worker, &session, sender)
        .await
        .is_err()
    {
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
        let _ = cluster.disconnect(&worker, &session).await;
        return;
    }
    let (mut sink, mut source) = socket.split();
    let mut registered = false;
    let registered_by = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut heartbeat_by = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let timeout = if registered {
            heartbeat_by
        } else {
            registered_by
        };
        tokio::select! {
            _=tokio::time::sleep_until(timeout)=>break,
            outgoing=receiver.recv()=>match outgoing {Some(frame)=>{if !cluster.transport_is_current(&worker,&session){break;}if !matches!(tokio::time::timeout(Duration::from_secs(5),sink.send(Message::Text(frame.to_string().into()))).await,Ok(Ok(()))){break;}},None=>break},
            incoming=source.next()=>{
                if !cluster.transport_is_current(&worker,&session){break;}
                let frame=match incoming {Some(Ok(Message::Text(text)))=>Frame::decode(&text),Some(Ok(Message::Ping(_)))=>continue,_=>break};
                let Ok(frame)=frame else {break};
                if frame.session_id!=session {break;}
                let response=match frame.kind.as_str() {
                    "REGISTER"=>match cluster.register(&worker,&session,&frame.data).await {Ok(reconcile)=>{registered=true;heartbeat_by=tokio::time::Instant::now()+Duration::from_secs(20);Ok(Some(reconcile))},Err(err)=>Err(err)},
                    "HEARTBEAT" if registered=>match cluster.heartbeat(&worker,&session,&frame.data).await {Ok(renew)=>{heartbeat_by=tokio::time::Instant::now()+Duration::from_secs(20);Ok(Some(renew))},Err(err)=>Err(err)},
                    "JOB_ACCEPT"|"JOB_REJECT"|"TOKEN_BATCH"|"JOB_PROGRESS"|"JOB_COMPLETE"|"JOB_FAILED" if registered=>cluster.apply_frame(&worker,&frame).await.map(|_|None),
                    "OP_PROGRESS"|"OP_RESULT" if registered=>cluster.apply_operation_frame(&worker,&frame).await.map(|_|None),
                    _=>Err(anyhow::anyhow!("unexpected worker frame")),
                };
                match response {Ok(Some(frame))=>if !matches!(tokio::time::timeout(Duration::from_secs(5),sink.send(Message::Text(frame.to_string().into()))).await,Ok(Ok(()))){break},Ok(None)=>(),Err(_)=>break}
            }
        }
    }
    let _ = tokio::time::timeout(Duration::from_secs(1), sink.send(Message::Close(None))).await;
    cluster
        .transports
        .remove_if(&worker, |_, entry| entry.0 == session);
    let _ = cluster.disconnect(&worker, &session).await;
}
