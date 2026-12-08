use super::{
    config::WorkerConfig,
    journal::{AttemptIdentity, BeginOutcome, Journal, OperationState},
    process::InstanceLock,
    runtime::Runtime,
    secrets,
    telemetry::Telemetry,
};
use crate::cluster::{
    diagnostics::{SessionEnd, SessionLog},
    protocol::{self, Frame},
};
use anyhow::{Context, Result, bail, ensure};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
    time::Instant,
};
use tokio_tungstenite::tungstenite::{Message, protocol::WebSocketConfig};
use tokio_util::sync::CancellationToken;

#[path = "connection_writer.rs"]
mod writer;

#[cfg(test)]
#[path = "connection_tls_tests.rs"]
mod tls_tests;

#[cfg(test)]
#[path = "connection_clock_tests.rs"]
mod clock_tests;

#[cfg(test)]
#[path = "connection_idle_tests.rs"]
mod idle_tests;

#[derive(Default)]
struct ControlTransport {
    #[cfg(test)]
    connector: Option<tokio_tungstenite::Connector>,
}

impl ControlTransport {
    async fn connect(
        &self,
        url: &str,
        config: WebSocketConfig,
    ) -> Result<
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
    > {
        #[cfg(test)]
        if let Some(connector) = &self.connector {
            return Ok(tokio_tungstenite::connect_async_tls_with_config(
                url,
                Some(config),
                false,
                Some(connector.clone()),
            )
            .await?
            .0);
        }
        Ok(
            tokio_tungstenite::connect_async_with_config(url, Some(config), false)
                .await?
                .0,
        )
    }
}

struct Active {
    identity: Option<AttemptIdentity>,
    cancel: CancellationToken,
    cancelled_by_master: bool,
    lease: watch::Sender<Instant>,
    deadline: Instant,
    task: Option<JoinHandle<(Runtime, Result<Value>)>>,
    fence: Option<writer::Fence>,
    failure_queued: bool,
    requires_gpu: bool,
}

impl Drop for Active {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            self.cancel.cancel();
            task.abort();
        }
    }
}

struct AbortTask<T>(JoinHandle<T>);
impl<T> Drop for AbortTask<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct OperationTask {
    signed: crate::cluster::signing::SignedOperation,
    task: Option<JoinHandle<(Runtime, Result<Value>)>>,
    cancel: CancellationToken,
    terminal: Option<Value>,
}

impl Drop for OperationTask {
    fn drop(&mut self) {
        self.cancel.cancel();
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

const IDLE_RETRY_BASE: Duration = Duration::from_secs(1);
const IDLE_RETRY_MAX: Duration = Duration::from_secs(30);

struct IdlePreparationRetry {
    next_attempt: Instant,
    delay: Duration,
    ready: bool,
}

impl IdlePreparationRetry {
    fn new(now: Instant) -> Self {
        Self {
            next_attempt: now,
            delay: IDLE_RETRY_BASE,
            ready: false,
        }
    }

    fn due(&self, now: Instant) -> bool {
        !self.ready && now >= self.next_attempt
    }

    fn failed(&mut self, now: Instant) {
        self.next_attempt = now + self.delay;
        self.delay = self.delay.saturating_mul(2).min(IDLE_RETRY_MAX);
        self.ready = false;
    }

    fn observe_health(&mut self, healthy: bool, now: Instant) {
        if self.ready && !healthy {
            self.failed(now);
        }
    }

    fn succeeded(&mut self) {
        self.delay = IDLE_RETRY_BASE;
        self.ready = true;
    }
}

#[derive(Debug)]
struct RestartAgent;
impl std::fmt::Display for RestartAgent {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Signed agent restart requested")
    }
}
impl std::error::Error for RestartAgent {}

pub async fn run(config: WorkerConfig) -> Result<()> {
    config.validate()?;
    let shutdown = CancellationToken::new();
    let signal = shutdown.clone();
    let _signal = AbortTask(tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        signal.cancel();
    }));
    let url = config.control_url.clone();
    run_restarting(config, url, shutdown, true).await
}

/// Explicit transport for integration tests; never selected by CLI/configuration.
pub async fn run_loopback_test(
    config: WorkerConfig,
    url: &str,
    shutdown: CancellationToken,
) -> Result<()> {
    config.validate()?;
    let parsed = url::Url::parse(url)?;
    ensure!(
        parsed.scheme() == "ws"
            && parsed
                .host_str()
                .and_then(|host| host.parse::<std::net::IpAddr>().ok())
                .is_some_and(|host| host.is_loopback())
            && !url.split_once("://").is_none_or(|(_, tail)| tail
                .split('/')
                .next()
                .unwrap_or("")
                .contains('@'))
            && parsed.query().is_none()
            && parsed.fragment().is_none(),
        "Test WebSocket must be explicit IP loopback without credentials/query"
    );
    run_restarting(config, url.into(), shutdown, false).await
}

async fn run_restarting(
    mut config: WorkerConfig,
    mut url: String,
    shutdown: CancellationToken,
    reload: bool,
) -> Result<()> {
    loop {
        let lock = InstanceLock::acquire(&config.root)?;
        let journal_path = config.root.join("state/operations.sqlite");
        let replacement = {
            let mut journal = Journal::open(&journal_path)?;
            super::release_update::import_handoff_result(&config, &mut journal)?;
            journal.pending_restart()?
        };
        if let Some(id) = replacement.as_deref() {
            if super::release_update::load_intent(&config, id)
                .is_ok_and(|intent| intent.state == "staged")
            {
                if let Err(error) = super::release_update::launch_handoff(&config, id) {
                    restart_failed(&journal_path, id)?;
                    return Err(error.context("Worker binary update handoff failed"));
                }
                return Ok(());
            }
        }
        if let Some(id) = &replacement {
            let loaded = (|| -> Result<WorkerConfig> {
                let fresh = WorkerConfig::load(&config.root.join("config/worker.json"))?;
                ensure!(
                    fresh.root == config.root && fresh.worker_id == config.worker_id,
                    "Restart cannot change durable worker identity/root"
                );
                validate_token(&secrets::load_token(
                    &fresh.root.join("config/worker.token"),
                )?)?;
                Ok(fresh)
            })();
            match loaded {
                Ok(fresh) => {
                    config = fresh;
                    if reload {
                        url = config.control_url.clone();
                    }
                }
                Err(error) => {
                    restart_failed(&journal_path, id)?;
                    return Err(error.context("Worker subsystem reload failed"));
                }
            }
        }
        let result = run_inner(
            config.clone(),
            url.clone(),
            shutdown.clone(),
            replacement.as_deref(),
            lock,
        )
        .await;
        if result
            .as_ref()
            .is_err_and(|error| error.downcast_ref::<RestartAgent>().is_some())
            && !shutdown.is_cancelled()
        {
            continue;
        }
        if result.is_err() {
            if let Some(id) = replacement {
                restart_failed(&journal_path, &id)?;
            }
        }
        return result;
    }
}

fn restart_failed(path: &std::path::Path, id: &str) -> Result<()> {
    let mut journal = Journal::open(path)?;
    if journal.pending_restart()?.as_deref() == Some(id) {
        journal.operation_event(
            id,
            "OP_RESULT",
            json!({"stage":"failed","success":false,"error_code":"restart_reload_failed"}),
            Some(OperationState::Failed),
        )?;
    }
    Ok(())
}

async fn run_inner(
    config: WorkerConfig,
    url: String,
    shutdown: CancellationToken,
    replacement: Option<&str>,
    _lock: InstanceLock,
) -> Result<()> {
    let token = secrets::load_token(&config.root.join("config/worker.token"))?;
    validate_token(&token)?;
    let mut journal = Journal::open(&config.root.join("state/operations.sqlite"))?;
    journal.interrupt_running()?;
    journal.interrupt_attempts()?;
    let healthy = Arc::new(AtomicBool::new(false));
    let mut initial_runtime = Runtime::new(config.clone(), healthy.clone()).await?;
    let lan_task = super::lan_sync::spawn(config.clone()).await?;
    if url.starts_with("ws://") {
        initial_runtime.loopback_media_transport(&url)?;
    }
    let mut runtime = Some(initial_runtime);
    let (telemetry_tx, telemetry) = watch::channel(Telemetry::sample(&config.root).await);
    let root = config.root.clone();
    let mut sampler = AbortTask(tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            if telemetry_tx.send(Telemetry::sample(&root).await).is_err() {
                break;
            }
        }
    }));
    let result = async {
        let mut failure = 0u32;
        while !shutdown.is_cancelled() {
            if runtime.is_none() {
                let mut replacement_runtime = Runtime::new(config.clone(), healthy.clone()).await?;
                if url.starts_with("ws://") { replacement_runtime.loopback_media_transport(&url)?; }
                runtime = Some(replacement_runtime);
            }
            let started = Instant::now();
            let result = session(
                &config,
                &url,
                &mut runtime,
                &mut journal,
                &telemetry,
                &healthy,
                &shutdown,
                replacement,
                &ControlTransport::default(),
            )
            .await;
            if let Some(runtime) = runtime.as_mut() {
                runtime.stop().await;
            }
            journal.interrupt_attempts()?;
            journal.interrupt_running()?;
            if shutdown.is_cancelled() {
                break;
            }
            if journal.pending_restart()?.as_deref().is_some_and(|id| Some(id) != replacement) {
                return Err(RestartAgent.into());
            }
            if result.as_ref().is_err_and(|error|error.downcast_ref::<RestartAgent>().is_some()) {
                return result;
            }
            if result.as_ref().is_err_and(|error| {
                error
                    .downcast_ref::<CredentialPersistenceFailure>()
                    .is_some()
            }) {
                return result;
            }
            if started.elapsed() > Duration::from_secs(60) {
                failure = 0;
            }
            let delay = reconnect_delay(failure);
            failure = failure.saturating_add(1);
            tracing::warn!(
                delay_ms = delay.as_millis(),
                "Worker control connection closed; retrying"
            );
            tokio::select! { _ = shutdown.cancelled() => break, _ = tokio::time::sleep(delay) => () }
        }
        Ok(())
    }.await;
    sampler.0.abort();
    let _ = (&mut sampler.0).await;
    if let Some(runtime) = runtime.as_mut() {
        runtime.shutdown().await?;
    }
    if let Some(task) = lan_task { task.abort(); }
    result
}

#[derive(Debug)]
struct CredentialPersistenceFailure;
impl std::fmt::Display for CredentialPersistenceFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Cannot persist exchanged reconnect credential")
    }
}
impl std::error::Error for CredentialPersistenceFailure {}

fn validate_token(token: &[u8]) -> Result<&str> {
    ensure!(
        !token.is_empty() && token.len() <= 8192 && !token.iter().any(u8::is_ascii_control),
        "Invalid protected worker credential"
    );
    Ok(std::str::from_utf8(token)?)
}

pub fn reconnect_delay(failures: u32) -> Duration {
    use ring::rand::SecureRandom;
    let cap_ms = (1000u64.saturating_mul(1u64 << failures.min(6))).min(60_000);
    let mut bytes = [0u8; 8];
    ring::rand::SystemRandom::new()
        .fill(&mut bytes)
        .expect("OS random source unavailable");
    Duration::from_millis(1000 + u64::from_le_bytes(bytes) % (cap_ms - 1000 + 1))
}

async fn session(
    config: &WorkerConfig,
    url: &str,
    runtime: &mut Option<Runtime>,
    journal: &mut Journal,
    telemetry: &watch::Receiver<Telemetry>,
    healthy: &Arc<AtomicBool>,
    shutdown: &CancellationToken,
    replacement: Option<&str>,
    transport: &ControlTransport,
) -> Result<()> {
    let mut record = SessionLog::new("worker");
    record.worker = Some(config.worker_id.clone());
    let result = async {
        let socket_config = WebSocketConfig::default()
            .max_message_size(Some(protocol::MAX_FRAME_BYTES))
            .max_frame_size(Some(protocol::MAX_FRAME_BYTES));
        let mut socket = tokio::select! {
            _ = shutdown.cancelled() => return Ok(()),
            connected = tokio::time::timeout(Duration::from_secs(10), transport.connect(url, socket_config)) => connected.context(SessionEnd::TransportFailure)?.context(SessionEnd::TransportFailure)?,
        };
        let token = secrets::load_token(&config.root.join("config/worker.token"))?;
        let auth = protocol::envelope(
            "AUTH",
            "",
            json!({"worker_id":config.worker_id,"token":validate_token(&token)?}),
        );
        let auth_sent_at = Instant::now();
        send(&mut socket, auth).await?;
        let welcome = tokio::time::timeout(Duration::from_secs(5), socket.next())
            .await
            .context(SessionEnd::AuthenticationTimeout)?
            .context(SessionEnd::RemoteEof)?.context(SessionEnd::TransportFailure)?;
        let Message::Text(text) = welcome else {
            return Err(SessionEnd::AuthenticationRejected.into())
        };
        let welcome = Frame::decode_master(&text).context(SessionEnd::MalformedFrame)?;
        ensure!(
            welcome.kind == "AUTH_OK"
                && welcome.data["worker_id"] == config.worker_id
                && welcome.data["heartbeat_seconds"] == 5
                && welcome.data["stale_seconds"] == 20,
            "Invalid AUTH_OK"
        );
        let clock = SessionClock::new(&welcome.ts, auth_sent_at)?;
        if let Some(token) = welcome.data["reconnect_token"].as_str() {
            secrets::replace_token(&config.root.join("config/worker.token"), token.as_bytes())
                .map_err(|_| CredentialPersistenceFailure)?;
        }
        let session = welcome.session_id;
        record.session = Some(session.clone());
        let current_token = secrets::load_token(&config.root.join("config/worker.token"))?;
        let worker_token = Arc::new(zeroize::Zeroizing::new(
            validate_token(&current_token)?.to_owned(),
        ));
        let metrics = telemetry.borrow().clone();
        let lan_sync = super::lan_sync::ensure_identity(config)?.and_then(|certificate| config.lan_sync.as_ref().map(|lan| json!({"address":lan.advertised_addr,"certificate_b64":base64::Engine::encode(&base64::engine::general_purpose::STANDARD, certificate)})));
        let register = json!({"hostname":super::telemetry::hostname(),"os_info":std::env::consts::OS,"models":runtime.as_ref().context("Runtime missing")?.inventory(),"command_profiles":super::commands::inventory(config)?,"lan_sync":lan_sync,"storage_roots":config.lifecycle.storage_roots,"vram_total_mb":metrics.vram_total_mb().unwrap_or(0),"vram_free_mb":metrics.vram_free_mb().unwrap_or(0),"disk_free_bytes":metrics.disk_free_bytes.unwrap_or(0),"capacity":1,"runtime_healthy":false,"active_attempts":journal.active_attempts()?,"telemetry":metrics});
        send(
            &mut socket,
            protocol::envelope("REGISTER", &session, register),
        )
        .await?;
        let (sink, source) = socket.split();
        registered_session(
            config,
            session,
            clock,
            worker_token,
            sink,
            source,
            runtime,
            journal,
            telemetry,
            healthy,
            shutdown,
            replacement,
            vec![zeroize::Zeroizing::new(validate_token(&token)?.to_owned())],
        )
        .await
    }.await;
    record.reason = match &result {
        Ok(()) => SessionEnd::LocalShutdown,
        Err(error) if error.is::<RestartAgent>() => SessionEnd::LocalRestart,
        Err(error)
            if error.is::<CredentialPersistenceFailure>() || error.is::<rusqlite::Error>() =>
        {
            SessionEnd::LocalStateFailure
        }
        Err(error) => error
            .downcast_ref::<SessionEnd>()
            .copied()
            .unwrap_or(SessionEnd::ApplicationRejected),
    };
    result
}

async fn registered_session(
    config: &WorkerConfig,
    session: String,
    clock: SessionClock,
    worker_token: Arc<zeroize::Zeroizing<String>>,
    sink: impl futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error>
    + Unpin
    + Send
    + 'static,
    mut source: impl futures_util::Stream<Item = Result<Message, tokio_tungstenite::tungstenite::Error>>
    + Unpin,
    runtime: &mut Option<Runtime>,
    journal: &mut Journal,
    telemetry: &watch::Receiver<Telemetry>,
    healthy: &Arc<AtomicBool>,
    shutdown: &CancellationToken,
    replacement: Option<&str>,
    initial_redactions: Vec<zeroize::Zeroizing<String>>,
) -> Result<()> {
    let (outgoing, outgoing_rx) = mpsc::channel::<writer::Outbound>(32);
    let (terminal_sent, mut terminals) = mpsc::channel(32);
    let mut writer = AbortTask(tokio::spawn(writer::run(
        sink,
        outgoing_rx,
        writer::State {
            session: session.clone(),
            metrics: telemetry.clone(),
            health: healthy.clone(),
            loaded_models: runtime.as_ref().context("Runtime missing")?.loaded_models(),
            journal: Journal::open(&config.root.join("state/operations.sqlite"))?,
            terminal_sent,
        },
    )));
    let (batches_tx, mut batches) = mpsc::channel::<Value>(32);
    let mut active: Option<Active> = None;
    let mut operation: Option<OperationTask> = None;
    let (operation_tx, mut operation_events) = mpsc::channel::<Value>(32);
    let mut reconciled = false;
    let mut idle_retry = IdlePreparationRetry::new(Instant::now());
    let mut master_by = Instant::now() + Duration::from_secs(20);
    let mut monitor = tokio::time::interval(Duration::from_secs(1));
    let result = async {
        loop {
            if active.is_none() && operation.as_ref().is_some_and(|operation|operation.task.is_none() && operation.terminal.is_none()) {
                let pending=operation.as_mut().context("Missing operation")?;
                let owned=runtime.take().context("Runtime missing")?;
                let signed=pending.signed.clone();
                let config=config.clone();
                let cancel=pending.cancel.clone();
                let output=operation_tx.clone();
                pending.task=Some(tokio::spawn(super::operations::run_with_redactions(config,owned,signed,cancel,output,initial_redactions.clone())));
            }
            // A completed task can still have unsent output. Keep its fence
            // alive until the writer confirms its terminal write, and clean up
            // before replacing queued success with one cancellation/failure ack.
            if let Some(pending) = active.as_mut() {
                if pending.task.is_none() && !pending.failure_queued && pending.fence.as_ref().is_some_and(|fence| !fence.live() && !fence.terminal_started.load(Ordering::Acquire)) {
                    pending.cancel.cancel();
                    if let Some(runtime) = runtime.as_mut() { runtime.stop().await; }
                    let identity = pending.identity.as_ref().context("Pending attempt identity missing")?;
                    let reason = execution_failure(pending);
                    tracing::warn!(worker = %config.worker_id, session = crate::cluster::diagnostics::safe_id(Some(&session)), reason, "Forest job execution failed");
                    let payload = json!({"reason":"Worker execution stopped or failed its runtime/lease safety gate","error_code":reason,"cancelled":pending.cancelled_by_master});
                    journal.finish_attempt(&identity.attempt_id, OperationState::Failed, Some(&payload.to_string()))?;
                    emit(&outgoing, identity, "JOB_FAILED", payload, pending.fence.as_ref())?;
                    pending.failure_queued = true;
                }
            }
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => return Ok(()),
                _ = tokio::time::sleep_until(master_by) => return Err(SessionEnd::LeaseChannelTimeout.into()),
                result = &mut writer.0 => { result.context(SessionEnd::ChannelClosed)??; return Err(SessionEnd::ChannelClosed.into()); }
                terminal = terminals.recv() => {
                    let attempt = terminal.context(SessionEnd::ChannelClosed)?;
                    if let Some(id)=attempt.strip_prefix("operation:") {
                        if operation.as_ref().is_some_and(|operation|operation.signed.operation.operation_id==id && operation.task.is_none()) {
                            operation.take();
                        }
                        continue;
                    }
                    ensure!(active.as_ref().and_then(|active| active.identity.as_ref()).is_some_and(|identity| identity.attempt_id == attempt), "Unexpected terminal write receipt");
                    active.take();
                }
                frame = source.next() => {
                    let frame = match frame {
                        Some(Ok(Message::Text(text))) => Frame::decode_master(&text).context(SessionEnd::MalformedFrame)?,
                        Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => continue,
                        Some(Ok(Message::Close(_))) => return Err(SessionEnd::RemoteClose.into()),
                        Some(Ok(_)) => return Err(SessionEnd::UnsupportedFrame.into()),
                        Some(Err(_)) => return Err(SessionEnd::TransportFailure.into()),
                        None => return Err(SessionEnd::RemoteEof.into()),
                    };
                    if frame.session_id != session { return Err(SessionEnd::StaleFrame.into()); }
                    match frame.kind.as_str() {
                        "RECONCILE" => {
                            ensure!(frame.data["unknown_attempt_action"] == "cancel", "Unsupported reconciliation policy");
                            let attempts = frame.data["attempts"].as_array().filter(|attempts| attempts.len() <= 128).context("Invalid reconcile attempts")?;
                            if let Some(active) = active.as_mut() {
                                if active.identity.as_ref().is_some_and(|identity| !attempts.iter().any(|attempt| matches_attempt(attempt, identity) && attempt["action"] == "continue")) { active.cancelled_by_master = true; active.cancel.cancel(); }
                            }
                            reconciled = true;
                            master_by = Instant::now() + Duration::from_secs(20);
                            if active.is_none() && operation.is_none() {
                                let metrics = telemetry.borrow().clone();
                                if idle_retry.due(Instant::now()) && runtime.as_ref().is_some_and(|owned| can_prepare_idle(config, owned, &metrics)) {
                                    start_warmup(config, runtime, &metrics, &mut active)?;
                                }
                            }
                        }
                        "LEASE_RENEW" if reconciled => {
                            master_by = Instant::now() + Duration::from_secs(20);
                            let leases = frame.data["leases"].as_array().filter(|leases| leases.len() <= 64).context("Invalid lease renewal")?;
                            if let Some(active) = active.as_mut() {
                                if let Some(identity) = &active.identity {
                                    for lease in leases {
                                        if lease["attempt_id"] == identity.attempt_id && lease["lease_id"] == identity.lease_id {
                                            let current = *active.lease.borrow();
                                            if let Some(expiry) = clock.renewal_deadline_at(lease["expires_at"].as_str().context("Invalid lease expiry")?, current, active.deadline, Instant::now())? {
                                                active.lease.send_replace(expiry);
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        "JOB_ASSIGN" if reconciled => {
                            let identity = AttemptIdentity { job_id:frame.field("job_id")?.into(), attempt_id:frame.field("attempt_id")?.into(), lease_id:frame.field("lease_id")?.into(), session_id:session.clone() };
                            ensure!(frame.data["worker_id"] == config.worker_id, "Assignment worker mismatch");
                            if !matches!(journal.begin_attempt(&identity, &frame.data)?, BeginOutcome::New) { continue; }
                            let workload=frame.data["request"]["workload"].as_str().unwrap_or("");
                            let can_run = operation.is_none() && active.is_none() && healthy.load(Ordering::Acquire) && matches!(workload,"text"|"embedding"|"image"|"video"|"audio") && super::operations::is_active(config,frame.data["model_id"].as_str().unwrap_or(""),frame.data["model_version"].as_str().unwrap_or("")) && runtime.as_ref().is_some_and(|runtime| runtime.supports_workload(workload,frame.data["model_id"].as_str().unwrap_or(""), frame.data["model_version"].as_str().unwrap_or("")));
                            if !can_run {
                                emit(&outgoing, &identity, "JOB_REJECT", json!({"reason":"Worker busy, workload unsupported, or exact model unavailable"}), None)?;
                                journal.finish_attempt(&identity.attempt_id, OperationState::Failed, None)?;
                                continue;
                            }
                            let now = Instant::now();
                            let deadline = clock.deadline_at(frame.data["deadline_at"].as_str().context("Missing deadline")?, 3600, now)?;
                            let (lease, lease_rx) = watch::channel(clock.assignment_lease_at(frame.field("lease_expires_at")?, deadline, now)?);
                            let cancel = CancellationToken::new();
                            let fence = writer::Fence { cancel: cancel.clone(), lease: lease.subscribe(), deadline, terminal_started: Arc::new(AtomicBool::new(false)) };
                            let task_cancel = cancel.clone();
                            let mut owned = runtime.take().context("Runtime missing")?;
                            let model = frame.field("model_id")?.to_owned();
                            let version = frame.field("model_version")?.to_owned();
                            let requires_gpu = owned.requires_gpu_for(&model, &version);
                            let input = frame.data["request"]["input"].clone();
                            let workload=workload.to_owned();
                            let job_id=identity.job_id.clone();
                            let attempt_id=identity.attempt_id.clone();
                            let worker_id=config.worker_id.clone();
                            let worker_session=session.clone();
                            let worker_token=worker_token.clone();
                            let output = batches_tx.clone();
                            journal.finish_attempt(&identity.attempt_id, OperationState::Running, None)?;
                            emit(&outgoing, &identity, "JOB_ACCEPT", json!({}), None)?;
                            let task = tokio::spawn(async move { let result = if workload=="text" {owned.execute(&model,&version,input,task_cancel,lease_rx,deadline,output).await} else if workload=="embedding" {owned.execute_embedding(&model,&version,input,task_cancel,lease_rx,deadline,output).await} else {owned.execute_media_workload(&workload,&model,&version,input,&job_id,&attempt_id,&worker_id,&worker_session,worker_token.as_str(),task_cancel,lease_rx,deadline,output).await}; (owned, result) });
                            active = Some(Active { identity:Some(identity), cancel, cancelled_by_master:false, lease, deadline, task:Some(task), fence:Some(fence), failure_queued:false, requires_gpu });
                        }
                        "JOB_CANCEL" if reconciled => {
                            if let Some(active) = active.as_mut() {
                                if active.identity.as_ref().is_some_and(|identity| matches_attempt(&frame.data, identity)) { active.cancelled_by_master = true; active.cancel.cancel(); }
                            }
                        }
                        "MODEL_OPERATION" if reconciled => {
                            let signed:crate::cluster::signing::SignedOperation=serde_json::from_value(frame.data["signed"].clone()).context("Invalid signed operation")?;
                            ensure!(operation.as_ref().is_none_or(|pending|pending.signed.operation.operation_id==signed.operation.operation_id),"Another signed operation is pending");
                            let outcome=super::operations::accept(config,journal,&signed)?;
                            let id=&signed.operation.operation_id;
                            if operation.is_some() {continue;}
                            if signed.operation.action == crate::cluster::signing::Action::ExecuteCommand && matches!(outcome,BeginOutcome::Existing(OperationState::Running|OperationState::Interrupted)) && journal.get(id)?.is_some_and(|record|record.result.is_none()) {
                                journal.operation_event(id,"OP_RESULT",json!({"stage":"failed","success":false,"error_code":"command_interrupted_outcome_unknown","result":{"outcome":"interrupted_unknown","automatic_retry":false}}),Some(OperationState::Interrupted))?;
                            }
                            if replacement == Some(id.as_str()) && journal.pending_restart()?.as_deref() == Some(id.as_str()) {
                                let result = match signed.operation.action {
                                    crate::cluster::signing::Action::RestartAgent => {
                                        json!({"stage":"complete","success":true,"result":{"restart_agent":true,"restart_mode":"worker_subsystem","os_process_restarted":false}})
                                    }
                                    crate::cluster::signing::Action::UpdateAgent => {
                                        super::release_update::result_for_replacement(config, id)?
                                    }
                                    _ => bail!("Restart intent action mismatch"),
                                };
                                // Redispatch after REGISTER/RECONCILE proves the master has
                                // fenced this operation to this replacement session.
                                let state = if result["success"] == true {OperationState::Succeeded} else {OperationState::Failed};
                                journal.operation_event(id,"OP_RESULT",result,Some(state))?;
                                for event in journal.operation_events(id,0)? {emit_operation(&outgoing,&session,event).await?;}
                                continue;
                            }
                            for event in journal.operation_events(id,0)? {emit_operation(&outgoing,&session,event).await?;}
                            if matches!(outcome,BeginOutcome::Existing(OperationState::Succeeded|OperationState::Failed)) || (signed.operation.action == crate::cluster::signing::Action::ExecuteCommand && matches!(outcome,BeginOutcome::Existing(OperationState::Running|OperationState::Interrupted))) {continue;}
                            if let Some(active)=active.as_ref().filter(|active|active.identity.is_none()) {active.cancel.cancel();}
                            operation=Some(OperationTask {signed,task:None,cancel:CancellationToken::new(),terminal:None});
                        }
                        _ => bail!("Unexpected or unsigned master command"),
                    }
                }
                event=operation_events.recv(), if operation.is_some()=>{
                    let event=event.context("Operation output closed")?;
                    if event["event_type"]=="OP_RESULT" {
                        operation.as_mut().context("Missing operation")?.terminal=Some(event);
                    } else {emit_operation(&outgoing,&session,event).await?;}
                }
                completed=operation_finished(&mut operation)=>{
                    let (returned,result)=completed?;
                    let pending=operation.as_mut().context("Missing operation result")?;
                    pending.task.take();
                    *runtime=Some(returned);
                    if result.as_ref().is_ok_and(|result|result["restart_agent"]==true) {return Err(RestartAgent.into());}
                    while let Ok(event)=operation_events.try_recv() {
                        if event["event_type"]=="OP_RESULT" {pending.terminal=Some(event);} else {emit_operation(&outgoing,&session,event).await?;}
                    }
                    let metrics=telemetry.borrow().clone();
                    let lan_sync = super::lan_sync::ensure_identity(config)?.and_then(|certificate| config.lan_sync.as_ref().map(|lan| json!({"address":lan.advertised_addr,"certificate_b64":base64::Engine::encode(&base64::engine::general_purpose::STANDARD, certificate)})));
                    let register=json!({"models":runtime.as_ref().context("Runtime missing")?.inventory(),"command_profiles":super::commands::inventory(config)?,"lan_sync":lan_sync,"storage_roots":config.lifecycle.storage_roots,"vram_total_mb":metrics.vram_total_mb().unwrap_or(0),"vram_free_mb":metrics.vram_free_mb().unwrap_or(0),"disk_free_bytes":metrics.disk_free_bytes.unwrap_or(0),"capacity":1,"runtime_healthy":false,"active_attempts":[]});
                    emit_raw(&outgoing,&session,"REGISTER",register).await?;
                    let terminal=match pending.terminal.clone() {Some(terminal)=>terminal,None=>journal.operation_event(&pending.signed.operation.operation_id,"OP_RESULT",json!({"stage":"failed","success":false,"error_code":"operation_failed"}),Some(OperationState::Failed))?};
                    pending.terminal=Some(terminal.clone());
                    emit_operation(&outgoing,&session,terminal).await?;
                }
                result = finished(&mut active) => {
                    let (mut returned, outcome) = result?;
                    let completed = active.as_mut().context("Missing completed attempt")?;
                    completed.task.take();
                    let preparation_succeeded = outcome.is_ok();
                    if let Some(identity) = &completed.identity {
                        let publish = !completed.cancel.is_cancelled() && Instant::now() < *completed.lease.borrow() && Instant::now() < completed.deadline;
                        if !publish || outcome.is_err() { returned.stop().await; }
                        while let Ok(batch) = batches.try_recv() { if publish { emit_runtime_output(&outgoing, identity, batch, completed.fence.as_ref())?; } }
                        let (kind, state, payload) = match outcome {
                            Ok(mut result) if publish => {
                                let timing = result.as_object_mut().and_then(|result| result.remove("_forest_timing"));
                                let mut payload = json!({"result":result});
                                if let Some(timing) = timing { payload["timing"] = timing; }
                                ("JOB_COMPLETE", OperationState::Succeeded, payload)
                            },
                            _ => {
                                let reason = execution_failure(completed);
                                tracing::warn!(worker = %config.worker_id, session = crate::cluster::diagnostics::safe_id(Some(&session)), reason, "Forest job execution failed");
                                ("JOB_FAILED", OperationState::Failed, json!({"reason":"Worker execution stopped or failed its runtime/lease safety gate","error_code":reason,"cancelled":completed.cancelled_by_master}))
                            },
                        };
                        journal.finish_attempt(&identity.attempt_id, state, Some(&payload.to_string()))?;
                        emit(&outgoing, identity, kind, payload, completed.fence.as_ref())?;
                        completed.failure_queued = kind == "JOB_FAILED";
                    }
                    let warmup = completed.identity.is_none();
                    *runtime = Some(returned);
                    if warmup {
                        if preparation_succeeded && runtime.as_mut().is_some_and(Runtime::healthy) { idle_retry.succeeded(); }
                        else { idle_retry.failed(Instant::now()); }
                        active.take();
                    }
                }
                batch = batches.recv(), if active.as_ref().is_some_and(|active| active.identity.is_some()) => {
                    let batch = batch.context("Runtime output closed")?;
                    if let Some(active) = &active {
                        if !active.cancel.is_cancelled() && Instant::now() < *active.lease.borrow() && Instant::now() < active.deadline { emit_runtime_output(&outgoing, active.identity.as_ref().unwrap(), batch, active.fence.as_ref())?; }
                        else { active.cancel.cancel(); }
                    }
                }
                _ = monitor.tick() => {
                    let metrics = telemetry.borrow().clone();
                    let requires_gpu = active.as_ref().map(|active| active.requires_gpu).or_else(|| runtime.as_ref().map(Runtime::requires_gpu)).unwrap_or(false);
                    if (requires_gpu && !metrics.gpu_memory_available()) || metrics.disk_free_bytes.is_none_or(|free| free == 0) {
                        healthy.store(false, Ordering::Release);
                        if let Some(active) = &active { active.cancel.cancel(); }
                        if let Some(runtime) = runtime.as_mut() { runtime.stop().await; }
                    } else if let Some(runtime) = runtime.as_mut() { runtime.monitor_health().await; }
                    idle_retry.observe_health(healthy.load(Ordering::Acquire), Instant::now());
                    if reconciled && active.is_none() && operation.is_none()
                        && idle_retry.due(Instant::now())
                        && runtime.as_ref().is_some_and(|owned| can_prepare_idle(config, owned, &metrics))
                    {
                        start_warmup(config, runtime, &metrics, &mut active)?;
                    }
                }
            }
        }
    }.await;
    if let Some(mut pending) = operation.take() {
        pending.cancel.cancel();
        if let Some(task) = pending.task.as_mut() {
            match tokio::time::timeout(Duration::from_secs(3), &mut *task).await {
                Ok(Ok((mut returned, _))) => {
                    returned.stop().await;
                    *runtime = Some(returned);
                }
                _ => {
                    task.abort();
                    let _ = task.await;
                }
            }
        }
    }
    if let Some(mut pending) = active.take() {
        pending.cancel.cancel();
        if let Some(task) = pending.task.as_mut() {
            match tokio::time::timeout(Duration::from_secs(3), &mut *task).await {
                Ok(Ok((mut returned, _))) => {
                    returned.stop().await;
                    *runtime = Some(returned);
                }
                _ => {
                    task.abort();
                    let _ = task.await;
                }
            }
        }
    }
    // Join the old socket writer before releasing the subsystem instance lock.
    if !writer.0.is_finished() {
        writer.0.abort();
        let _ = (&mut writer.0).await;
    }
    result
}

fn execution_failure(active: &Active) -> &'static str {
    if active.cancelled_by_master {
        "master_cancelled"
    } else if Instant::now() >= active.deadline {
        "job_deadline"
    } else if Instant::now() >= *active.lease.borrow() {
        "lease_expired"
    } else if active.cancel.is_cancelled() {
        "execution_cancelled"
    } else {
        "runtime_failed"
    }
}

fn idle_model(config: &WorkerConfig, runtime: &Runtime) -> Option<(String, String)> {
    let inventory = runtime.inventory();
    let models = inventory.as_array()?;
    models
        .iter()
        .find(|model| model["active"] == true && model["resource_class"] == "endpoint")
        .or_else(|| models.iter().find(|model| model["active"] == true))
        .and_then(|model| {
            let model_id = model["model_id"].as_str()?;
            let version = model["version"].as_str()?;
            super::operations::is_active(config, model_id, version)
                .then(|| (model_id.to_owned(), version.to_owned()))
        })
}

fn can_prepare_idle(config: &WorkerConfig, runtime: &Runtime, metrics: &Telemetry) -> bool {
    let Some((model_id, version)) = idle_model(config, runtime) else {
        return false;
    };
    metrics.disk_free_bytes.is_some_and(|free| free > 0)
        && (!runtime.requires_gpu_for(&model_id, &version) || metrics.gpu_memory_available())
}

fn start_warmup(
    config: &WorkerConfig,
    runtime: &mut Option<Runtime>,
    metrics: &Telemetry,
    active: &mut Option<Active>,
) -> Result<()> {
    if active.is_some()
        || !runtime
            .as_ref()
            .is_some_and(|runtime| can_prepare_idle(config, runtime, metrics))
    {
        return Ok(());
    }
    let owned = runtime.as_ref().context("Runtime missing")?;
    let Some((model_id, version)) = idle_model(config, owned) else {
        return Ok(());
    };
    let mut owned = runtime.take().context("Runtime missing")?;
    let requires_gpu = owned.requires_gpu_for(&model_id, &version);
    let cancel = CancellationToken::new();
    let task_cancel = cancel.clone();
    let task = tokio::spawn(async move {
        let result = tokio::select! { biased; _ = task_cancel.cancelled() => Err(anyhow::anyhow!("Warmup cancelled")), result = owned.prepare(&model_id, &version) => result.map(|_| Value::Null) };
        if result.is_err() {
            owned.stop().await;
        }
        (owned, result)
    });
    let (lease, _) = watch::channel(Instant::now());
    *active = Some(Active {
        identity: None,
        cancel,
        cancelled_by_master: false,
        lease,
        deadline: Instant::now(),
        task: Some(task),
        fence: None,
        failure_queued: false,
        requires_gpu,
    });
    Ok(())
}

async fn operation_finished(
    operation: &mut Option<OperationTask>,
) -> Result<(Runtime, Result<Value>)> {
    match operation
        .as_mut()
        .and_then(|operation| operation.task.as_mut())
    {
        Some(task) => Ok(task.await?),
        None => std::future::pending().await,
    }
}

async fn emit_raw(
    outgoing: &mpsc::Sender<writer::Outbound>,
    session: &str,
    kind: &str,
    data: Value,
) -> Result<()> {
    outgoing
        .send(writer::Outbound {
            identity: AttemptIdentity {
                job_id: String::new(),
                attempt_id: String::new(),
                lease_id: String::new(),
                session_id: session.into(),
            },
            kind: kind.into(),
            data,
            fence: None,
        })
        .await
        .context(SessionEnd::ChannelClosed)
}

async fn emit_operation(
    outgoing: &mpsc::Sender<writer::Outbound>,
    session: &str,
    mut event: Value,
) -> Result<()> {
    let kind = event
        .as_object_mut()
        .and_then(|event| event.remove("event_type"))
        .and_then(|kind| kind.as_str().map(str::to_owned))
        .context("Invalid durable operation event")?;
    emit_raw(outgoing, session, &kind, event).await
}

async fn finished(active: &mut Option<Active>) -> Result<(Runtime, Result<Value>)> {
    match active {
        Some(active) if active.task.is_some() => Ok((active.task.as_mut().unwrap()).await?),
        Some(_) => std::future::pending().await,
        None => std::future::pending().await,
    }
}

fn emit(
    outgoing: &mpsc::Sender<writer::Outbound>,
    identity: &AttemptIdentity,
    kind: &str,
    mut data: Value,
    fence: Option<&writer::Fence>,
) -> Result<()> {
    data["job_id"] = json!(identity.job_id);
    data["attempt_id"] = json!(identity.attempt_id);
    data["lease_id"] = json!(identity.lease_id);
    // Reserve enough serialized room for the durable send-time sequence.
    data["seq"] = json!(i64::MAX);
    let frame = protocol::envelope(kind, &identity.session_id, data.clone());
    ensure!(
        frame.to_string().len() <= protocol::MAX_FRAME_BYTES,
        "Outgoing frame exceeds bound"
    );
    outgoing
        .try_send(writer::Outbound {
            identity: identity.clone(),
            kind: kind.into(),
            data,
            fence: fence.cloned(),
        })
        .map_err(|_| anyhow::Error::from(SessionEnd::ChannelClosed))
}

fn emit_runtime_output(
    outgoing: &mpsc::Sender<writer::Outbound>,
    identity: &AttemptIdentity,
    mut data: Value,
    fence: Option<&writer::Fence>,
) -> Result<()> {
    let (kind, data) = if let Some(progress) = data
        .as_object_mut()
        .and_then(|object| object.remove("_job_progress"))
    {
        ("JOB_PROGRESS", progress)
    } else {
        ("TOKEN_BATCH", data)
    };
    emit(outgoing, identity, kind, data, fence)
}

fn matches_attempt(data: &Value, identity: &AttemptIdentity) -> bool {
    data["job_id"] == identity.job_id
        && data["attempt_id"] == identity.attempt_id
        && data["lease_id"] == identity.lease_id
}

/// One authenticated master time origin for this session. AUTH_OK is stamped
/// after the master receives AUTH; mapping that stamp to the instant BEFORE
/// AUTH is sent makes network/auth delay shorten local allowances. Anchoring at
/// receipt (or resetting on renewal) could instead extend a master lease.
struct SessionClock {
    master: chrono::DateTime<chrono::FixedOffset>,
    local: Instant,
}

impl SessionClock {
    fn new(master: &str, auth_sent_at: Instant) -> Result<Self> {
        Ok(Self {
            master: chrono::DateTime::parse_from_rfc3339(master)?,
            local: auth_sent_at,
        })
    }

    fn deadline_at(&self, timestamp: &str, max_seconds: u64, now: Instant) -> Result<Instant> {
        self.map_deadline(
            chrono::DateTime::parse_from_rfc3339(timestamp)?,
            max_seconds,
            now,
        )
    }

    fn map_deadline(
        &self,
        timestamp: chrono::DateTime<chrono::FixedOffset>,
        max_seconds: u64,
        now: Instant,
    ) -> Result<Instant> {
        let elapsed = timestamp.signed_duration_since(self.master).to_std()?;
        let expiry = self
            .local
            .checked_add(elapsed)
            .context("Excessive master deadline")?;
        ensure!(
            expiry > now && expiry.duration_since(now) <= Duration::from_secs(max_seconds),
            "Expired or excessive master deadline"
        );
        Ok(expiry)
    }

    fn assignment_lease_at(
        &self,
        timestamp: &str,
        deadline: Instant,
        now: Instant,
    ) -> Result<Instant> {
        ensure!(deadline > now, "Expired job deadline");
        Ok(self.deadline_at(timestamp, 20, now)?.min(deadline))
    }

    fn renewal_deadline_at(
        &self,
        timestamp: &str,
        current: Instant,
        deadline: Instant,
        now: Instant,
    ) -> Result<Option<Instant>> {
        if now >= current || now >= deadline {
            return Ok(None);
        }
        Ok(Some(self.deadline_at(timestamp, 20, now)?.min(deadline)))
    }
}

pub fn timestamp_deadline(timestamp: &str, max_seconds: i64) -> Result<Instant> {
    let remaining =
        chrono::DateTime::parse_from_rfc3339(timestamp)?.signed_duration_since(chrono::Utc::now());
    ensure!(
        remaining > chrono::Duration::zero() && remaining <= chrono::Duration::seconds(max_seconds),
        "Expired or excessive deadline"
    );
    Ok(Instant::now() + remaining.to_std()?)
}

async fn send(
    sink: &mut (impl futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin),
    frame: Value,
) -> Result<()> {
    tokio::time::timeout(
        Duration::from_secs(2),
        sink.send(Message::Text(frame.to_string().into())),
    )
    .await
    .context(SessionEnd::SendFailure)?
    .context(SessionEnd::SendFailure)?;
    Ok(())
}
