use super::{AttemptIdentity, Journal, Telemetry};
use crate::cluster::{diagnostics::SessionEnd, protocol};
use anyhow::{Context, Result, ensure};
use futures_util::SinkExt;
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;
use tokio::{
    sync::{mpsc, watch},
    time::Instant,
};
use tokio_tungstenite::tungstenite::{Error, Message};
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub(super) struct Fence {
    pub cancel: CancellationToken,
    pub lease: watch::Receiver<Instant>,
    pub deadline: Instant,
    pub terminal_started: Arc<AtomicBool>,
}

impl Fence {
    pub fn live(&self) -> bool {
        !self.cancel.is_cancelled()
            && Instant::now() < *self.lease.borrow()
            && Instant::now() < self.deadline
            && !self.terminal_started.load(Ordering::Acquire)
    }
}

pub(super) struct Outbound {
    pub identity: AttemptIdentity,
    pub kind: String,
    pub data: Value,
    pub fence: Option<Fence>,
}

pub(super) struct State {
    pub session: String,
    pub metrics: watch::Receiver<Telemetry>,
    pub health: Arc<AtomicBool>,
    pub loaded_models: watch::Receiver<Value>,
    pub journal: Journal,
    pub terminal_sent: mpsc::Sender<String>,
}

pub(super) async fn run(
    mut sink: impl futures_util::Sink<Message, Error = Error> + Unpin,
    mut outgoing: mpsc::Receiver<Outbound>,
    mut state: State,
) -> Result<()> {
    let mut heartbeat = tokio::time::interval_at(
        Instant::now() + Duration::from_secs(5),
        Duration::from_secs(5),
    );
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        let frame = tokio::select! {
            biased;
            _ = heartbeat.tick() => {
                let metrics = state.metrics.borrow().clone();
                let snapshot = state.loaded_models.borrow().clone();
                let endpoint = snapshot.as_array().is_some_and(|models| models.len() == 1 && models[0]["runtime"] == "openai-compatible" && models[0]["resource_class"] == "endpoint" && models[0]["verified"] == true && models[0]["is_loaded"] == true);
                let runtime_healthy = state.health.load(Ordering::Acquire) && (endpoint || metrics.gpu_memory_available()) && metrics.disk_free_bytes.is_some_and(|free| free > 0);
                let loaded_models = if runtime_healthy { snapshot } else { json!([]) };
                super::send(&mut sink, protocol::envelope("HEARTBEAT", &state.session, json!({"hostname":super::super::telemetry::hostname(),"os_info":std::env::consts::OS,"vram_free_mb":metrics.vram_free_mb().unwrap_or(0),"disk_free_bytes":metrics.disk_free_bytes.unwrap_or(0),"runtime_healthy":runtime_healthy,"loaded_models":loaded_models,"telemetry":metrics}))).await?;
                continue;
            }
            frame = outgoing.recv() => match frame { Some(frame) => frame, None => return Ok(()) },
        };
        ensure!(
            frame.identity.session_id == state.session,
            "Queued output belongs to another session"
        );
        if matches!(
            frame.kind.as_str(),
            "OP_PROGRESS" | "OP_RESULT" | "REGISTER"
        ) {
            let operation = frame.data["operation_id"].as_str().map(str::to_owned);
            super::send(
                &mut sink,
                protocol::envelope(&frame.kind, &state.session, frame.data),
            )
            .await?;
            if frame.kind == "OP_RESULT" {
                state
                    .terminal_sent
                    .try_send(format!(
                        "operation:{}",
                        operation.context("Missing operation receipt identity")?
                    ))
                    .context(SessionEnd::ChannelClosed)?;
            }
            continue;
        }
        let terminal = matches!(frame.kind.as_str(), "JOB_COMPLETE" | "JOB_FAILED");
        let sent = write_attempt(&mut sink, &mut state.journal, frame).await?;
        if terminal {
            if let Some(attempt) = sent {
                state
                    .terminal_sent
                    .try_send(attempt)
                    .context(SessionEnd::ChannelClosed)?;
            }
        }
    }
}

async fn write_attempt(
    sink: &mut (impl futures_util::Sink<Message, Error = Error> + Unpin),
    journal: &mut Journal,
    frame: Outbound,
) -> Result<Option<String>> {
    tokio::time::timeout(Duration::from_secs(2), async move {
        // poll_ready may wait behind transport pressure. Recheck only after it
        // returns, with no await between the safety gate and start_send.
        futures_util::future::poll_fn(|cx| sink.poll_ready_unpin(cx)).await?;
        let live_output = matches!(
            frame.kind.as_str(),
            "TOKEN_BATCH" | "JOB_COMPLETE" | "JOB_PROGRESS"
        );
        if live_output && !frame.fence.as_ref().is_some_and(Fence::live) {
            return Ok(None);
        }
        let mut data = frame.data;
        data["job_id"] = json!(frame.identity.job_id);
        data["attempt_id"] = json!(frame.identity.attempt_id);
        data["lease_id"] = json!(frame.identity.lease_id);
        let sequence = journal.next_attempt_sequence(&frame.identity.attempt_id)?;
        data["seq"] = json!(sequence);
        let encoded = protocol::envelope(&frame.kind, &frame.identity.session_id, data).to_string();
        ensure!(
            encoded.len() <= protocol::MAX_FRAME_BYTES,
            "Outgoing frame exceeds bound"
        );
        // Durable allocation/serialization can itself cross the deadline. The
        // writer owns this attempt's sequence, so retract an unsent reservation
        // rather than leave a gap before the post-cleanup failure ack.
        let stale = live_output && !frame.fence.as_ref().is_some_and(Fence::live);
        let duplicate_terminal = !stale
            && matches!(frame.kind.as_str(), "JOB_COMPLETE" | "JOB_FAILED")
            && frame
                .fence
                .as_ref()
                .context("Terminal output missing attempt fence")?
                .terminal_started
                .swap(true, Ordering::AcqRel);
        if stale || duplicate_terminal {
            journal.retract_unsent_attempt_sequence(&frame.identity.attempt_id, sequence)?;
            return Ok(None);
        }
        sink.start_send_unpin(Message::Text(encoded.into()))?;
        sink.flush().await?;
        Ok(Some(frame.identity.attempt_id))
    })
    .await
    .context(SessionEnd::SendFailure)?
    .context(SessionEnd::SendFailure)
}

#[cfg(test)]
#[path = "connection_writer_tests.rs"]
mod tests;
