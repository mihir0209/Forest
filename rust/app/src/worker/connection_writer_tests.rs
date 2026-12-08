use super::*;
#[cfg(unix)]
use crate as worker_fixture_api;
use crate::worker::{connection::emit, journal::OperationState};
use futures_util::Sink;
use std::{
    pin::Pin,
    sync::Mutex,
    task::{Context as TaskContext, Poll, Waker},
};

#[cfg(unix)]
#[path = "../../tests/fixtures/worker.rs"]
mod fixture;

#[derive(Default)]
struct Hold {
    released: AtomicBool,
    block_ready: AtomicBool,
    waker: Mutex<Option<Waker>>,
}

impl Hold {
    fn release(&self) {
        self.released.store(true, Ordering::Release);
        if let Some(waker) = self.waker.lock().unwrap().take() {
            waker.wake();
        }
    }
}

struct DelayedSink {
    hold: Arc<Hold>,
    hold_after: usize,
    sent: usize,
    started: mpsc::UnboundedSender<Value>,
}

impl Sink<Message> for DelayedSink {
    type Error = Error;
    fn poll_ready(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Result<(), Error>> {
        let mut waker = self.hold.waker.lock().unwrap();
        if self.hold.block_ready.load(Ordering::Acquire)
            && !self.hold.released.load(Ordering::Acquire)
        {
            *waker = Some(cx.waker().clone());
            Poll::Pending
        } else {
            Poll::Ready(Ok(()))
        }
    }
    fn start_send(mut self: Pin<&mut Self>, frame: Message) -> Result<(), Error> {
        self.sent += 1;
        self.started
            .send(serde_json::from_str(frame.to_text()?).unwrap())
            .unwrap();
        Ok(())
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Result<(), Error>> {
        let mut waker = self.hold.waker.lock().unwrap();
        if self.sent < self.hold_after || self.hold.released.load(Ordering::Acquire) {
            Poll::Ready(Ok(()))
        } else {
            *waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }
    fn poll_close(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Result<(), Error>> {
        self.poll_flush(cx)
    }
}

struct WriterTest {
    root: std::path::PathBuf,
    journal: Journal,
    identity: AttemptIdentity,
    outgoing: mpsc::Sender<Outbound>,
    started: mpsc::UnboundedReceiver<Value>,
    hold: Arc<Hold>,
    task: tokio::task::JoinHandle<Result<()>>,
    receipts: mpsc::Receiver<String>,
}

#[tokio::test]
async fn endpoint_heartbeat_reports_readiness_without_inventing_gpu_telemetry() {
    let root = std::env::temp_dir().join(format!(
        "forest-endpoint-heartbeat-{}",
        protocol::identifier()
    ));
    std::fs::create_dir_all(&root).unwrap();
    let (outgoing, receiver) = mpsc::channel(1);
    let (started, mut frames) = mpsc::unbounded_channel();
    let (terminal_sent, _receipts) = mpsc::channel(1);
    let state = State {
        session: "endpoint-session".into(),
        metrics: watch::channel(Telemetry { disk_free_bytes: Some(1000), ..Telemetry::default() }).1,
        health: Arc::new(AtomicBool::new(true)),
        loaded_models: watch::channel(json!([{"model_id":"endpoint-text","version":"v1","runtime":"openai-compatible","resource_class":"endpoint","verified":true,"is_loaded":true}])).1,
        journal: Journal::open(&root.join("journal.sqlite")).unwrap(),
        terminal_sent,
    };
    let task = tokio::spawn(run(
        DelayedSink {
            hold: Arc::new(Hold::default()),
            hold_after: usize::MAX,
            sent: 0,
            started,
        },
        receiver,
        state,
    ));
    let heartbeat = tokio::time::timeout(Duration::from_secs(7), frames.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(heartbeat["type"], "HEARTBEAT");
    assert_eq!(heartbeat["runtime_healthy"], true);
    assert_eq!(heartbeat["loaded_models"][0]["resource_class"], "endpoint");
    assert_eq!(heartbeat["vram_free_mb"], 0);
    assert!(heartbeat["telemetry"]["gpus"].is_null());
    drop(outgoing);
    task.await.unwrap().unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

impl WriterTest {
    fn new(hold_after: usize) -> Self {
        let root = std::env::temp_dir().join(format!("forest-writer-{}", protocol::identifier()));
        std::fs::create_dir_all(&root).unwrap();
        let mut journal = Journal::open(&root.join("journal.sqlite")).unwrap();
        let identity = AttemptIdentity {
            job_id: "job".into(),
            attempt_id: "attempt".into(),
            lease_id: "lease".into(),
            session_id: "session".into(),
        };
        journal.begin_attempt(&identity, &json!({})).unwrap();
        let (outgoing, receiver) = mpsc::channel(32);
        let (started, received) = mpsc::unbounded_channel();
        let (terminal_sent, receipts) = mpsc::channel(32);
        let hold = Arc::new(Hold::default());
        let state = State {
            session: "session".into(),
            metrics: watch::channel(Telemetry::default()).1,
            health: Arc::new(AtomicBool::new(false)),
            loaded_models: watch::channel(json!([])).1,
            journal: Journal::open(&root.join("journal.sqlite")).unwrap(),
            terminal_sent,
        };
        let task = tokio::spawn(run(
            DelayedSink {
                hold: hold.clone(),
                hold_after,
                sent: 0,
                started,
            },
            receiver,
            state,
        ));
        Self {
            root,
            journal,
            identity,
            outgoing,
            started: received,
            hold,
            task,
            receipts,
        }
    }

    fn queue(&self, kind: &str, data: Value, fence: Option<&Fence>) {
        emit(&self.outgoing, &self.identity, kind, data, fence).unwrap();
    }

    async fn next(&mut self) -> Value {
        tokio::time::timeout(Duration::from_secs(6), self.started.recv())
            .await
            .unwrap()
            .unwrap()
    }

    async fn finish(self, next_sequence: i64) {
        self.task.abort();
        let _ = self.task.await;
        drop(self.journal);
        let journal = Journal::open(&self.root.join("journal.sqlite")).unwrap();
        assert_eq!(
            journal.next_attempt_sequence("attempt").unwrap(),
            next_sequence
        );
        drop(journal);
        std::fs::remove_dir_all(self.root).unwrap();
    }
}

fn fence(lease: Instant, deadline: Instant) -> (watch::Sender<Instant>, Fence) {
    let (lease_tx, lease) = watch::channel(lease);
    (
        lease_tx,
        Fence {
            cancel: CancellationToken::new(),
            lease,
            deadline,
            terminal_started: Arc::new(AtomicBool::new(false)),
        },
    )
}

#[cfg(unix)]
#[tokio::test]
async fn queued_live_output_is_fenced_but_post_cleanup_cancel_ack_is_contiguous() {
    let mut test = WriterTest::new(2);
    let expires = Instant::now() + Duration::from_secs(20);
    let (_lease, fence) = fence(expires, expires);
    let mut command = tokio::process::Command::new("/bin/sleep");
    command.arg("300");
    let mut child = crate::worker::process::SupervisedChild::spawn(&mut command).unwrap();
    test.queue("JOB_ACCEPT", json!({}), None);
    assert_eq!(test.next().await["seq"], 1);
    test.queue(
        "TOKEN_BATCH",
        json!({"tokens":["write already started"]}),
        Some(&fence),
    );
    let started = test.next().await;
    assert_eq!(started["type"], "TOKEN_BATCH");
    assert_eq!(started["seq"], 2);
    test.queue("TOKEN_BATCH", json!({"tokens":["unsent"]}), Some(&fence));
    test.queue("JOB_COMPLETE", json!({"result":"unsent"}), Some(&fence));
    // The control path must finish cleanup and queue the acknowledgement while
    // the writer is still blocked in a different, already-started write.
    fence.cancel.cancel();
    child.terminate().await.unwrap();
    assert!(child.child_mut().try_wait().unwrap().is_some());
    test.journal
        .finish_attempt("attempt", OperationState::Failed, None)
        .unwrap();
    test.queue("JOB_FAILED", json!({"cancelled":true}), Some(&fence));
    test.queue("JOB_FAILED", json!({"cancelled":true}), Some(&fence));
    assert!(test.started.try_recv().is_err());
    test.hold.release();
    let ack = test.next().await;
    assert_eq!(
        ack["type"], "JOB_FAILED",
        "queued live output must not start after cancellation"
    );
    assert_eq!(ack["seq"], 3);
    assert_eq!(ack["cancelled"], true);
    assert_eq!(ack["session_id"], "session");
    assert_eq!(ack["attempt_id"], "attempt");
    assert_eq!(ack["job_id"], "job");
    assert_eq!(ack["lease_id"], "lease");
    assert_eq!(test.receipts.recv().await.unwrap(), "attempt");
    assert_eq!(test.next().await["type"], "HEARTBEAT");
    assert!(
        test.receipts.try_recv().is_err(),
        "only one terminal ack may be delivered"
    );
    test.finish(4).await;
}

#[tokio::test]
async fn queued_completion_cannot_start_after_lease_or_deadline_expiry() {
    for expired_bound in ["lease", "deadline"] {
        let mut test = WriterTest::new(1);
        let short = Instant::now() + Duration::from_millis(30);
        let long = short + Duration::from_secs(20);
        let (_lease, fence) = if expired_bound == "lease" {
            fence(short, long)
        } else {
            fence(long, short)
        };
        test.queue("JOB_ACCEPT", json!({}), None);
        assert_eq!(test.next().await["seq"], 1);
        test.queue("JOB_COMPLETE", json!({"result":"unsent"}), Some(&fence));
        tokio::time::sleep_until(short + Duration::from_millis(10)).await;
        test.hold.release();
        assert!(
            tokio::time::timeout(Duration::from_millis(100), test.started.recv())
                .await
                .is_err(),
            "{expired_bound}: expired queued success must not start transmission"
        );
        test.queue("JOB_FAILED", json!({"cancelled":false}), Some(&fence));
        let failed = test.next().await;
        assert_eq!(failed["type"], "JOB_FAILED");
        assert_eq!(failed["seq"], 2);
        assert_eq!(test.receipts.recv().await.unwrap(), "attempt");
        test.finish(3).await;
    }
}

#[tokio::test]
async fn cancellation_while_sink_is_not_ready_is_checked_before_start_send() {
    let mut test = WriterTest::new(usize::MAX);
    let expires = Instant::now() + Duration::from_secs(20);
    let (_lease, fence) = fence(expires, expires);
    test.queue("JOB_ACCEPT", json!({}), None);
    assert_eq!(test.next().await["seq"], 1);
    test.hold.block_ready.store(true, Ordering::Release);
    test.queue("TOKEN_BATCH", json!({"tokens":["unsent"]}), Some(&fence));
    tokio::time::timeout(Duration::from_secs(1), async {
        while test.hold.waker.lock().unwrap().is_none() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    fence.cancel.cancel();
    test.queue("JOB_FAILED", json!({"cancelled":true}), Some(&fence));
    test.hold.release();
    let ack = test.next().await;
    assert_eq!(ack["type"], "JOB_FAILED");
    assert_eq!(ack["seq"], 2);
    assert_eq!(test.receipts.recv().await.unwrap(), "attempt");
    test.finish(3).await;
}

#[tokio::test]
async fn queued_completion_observes_a_live_lease_renewal_and_is_delivered_once() {
    let mut test = WriterTest::new(1);
    let short = Instant::now() + Duration::from_millis(30);
    let long = short + Duration::from_secs(20);
    let (lease, fence) = fence(short, long);
    test.queue("JOB_ACCEPT", json!({}), None);
    assert_eq!(test.next().await["seq"], 1);
    test.queue("JOB_COMPLETE", json!({"result":"valid"}), Some(&fence));
    lease.send_replace(long);
    tokio::time::sleep_until(short + Duration::from_millis(10)).await;
    test.hold.release();
    let complete = test.next().await;
    assert_eq!(complete["type"], "JOB_COMPLETE");
    assert_eq!(complete["seq"], 2);
    assert_eq!(complete["result"], "valid");
    assert_eq!(test.receipts.recv().await.unwrap(), "attempt");
    test.finish(3).await;
}

#[tokio::test]
async fn completion_expiring_during_durable_sequence_reservation_leaves_no_wire_gap() {
    let mut test = WriterTest::new(1);
    test.queue("JOB_ACCEPT", json!({}), None);
    assert_eq!(test.next().await["seq"], 1);
    let path = test.root.join("journal.sqlite");
    let (locked, lock_ready) = std::sync::mpsc::sync_channel(0);
    let blocker = std::thread::spawn(move || {
        let connection = rusqlite::Connection::open(path).unwrap();
        connection.execute_batch("BEGIN IMMEDIATE").unwrap();
        locked.send(()).unwrap();
        std::thread::sleep(Duration::from_millis(100));
        connection.execute_batch("ROLLBACK").unwrap();
    });
    lock_ready.recv().unwrap();
    let deadline = Instant::now() + Duration::from_millis(30);
    let (_lease, fence) = fence(deadline + Duration::from_secs(20), deadline);
    test.queue("JOB_COMPLETE", json!({"result":"unsent"}), Some(&fence));
    test.hold.release();
    assert!(
        tokio::time::timeout(Duration::from_millis(200), test.started.recv())
            .await
            .is_err(),
        "completion must be checked again after durable sequence allocation"
    );
    blocker.join().unwrap();
    test.queue("JOB_FAILED", json!({"cancelled":false}), Some(&fence));
    let failed = test.next().await;
    assert_eq!(failed["type"], "JOB_FAILED");
    assert_eq!(failed["seq"], 2);
    assert_eq!(test.receipts.recv().await.unwrap(), "attempt");
    test.finish(3).await;
}

#[cfg(unix)]
#[tokio::test]
async fn invalid_initial_assignment_expiries_never_start_execution() {
    use crate::worker::runtime::Runtime;
    use tokio_stream::wrappers::UnboundedReceiverStream;
    let mut unsafe_assignments = Vec::new();
    for (label, expiry) in [
        ("missing", None),
        ("malformed", Some(json!("malformed"))),
        (
            "expired",
            Some(json!(
                (chrono::Utc::now() - chrono::Duration::seconds(1)).to_rfc3339()
            )),
        ),
        (
            "excessive",
            Some(json!(
                (chrono::Utc::now() + chrono::Duration::seconds(120)).to_rfc3339()
            )),
        ),
    ] {
        let fixture = fixture::Fixture::new("hang").await;
        let healthy = Arc::new(AtomicBool::new(false));
        let runtime = Runtime::new(fixture.config.clone(), healthy.clone())
            .await
            .unwrap();
        let metrics = watch::channel(Telemetry::sample(&fixture.root).await).1;
        let mut journal = Journal::open(&fixture.root.join("state/operations.sqlite")).unwrap();
        let (control, source) = mpsc::unbounded_channel();
        let (started, mut frames) = mpsc::unbounded_channel();
        let shutdown = CancellationToken::new();
        let stop = shutdown.clone();
        let config = fixture.config.clone();
        let mut task = tokio::spawn(async move {
            let mut runtime = Some(runtime);
            let result = super::super::registered_session(
                &config,
                "session".into(),
                super::super::SessionClock::new(&chrono::Utc::now().to_rfc3339(), Instant::now())
                    .unwrap(),
                Arc::new(zeroize::Zeroizing::new("test-credential".into())),
                DelayedSink {
                    hold: Arc::new(Hold::default()),
                    hold_after: usize::MAX,
                    sent: 0,
                    started,
                },
                UnboundedReceiverStream::new(source),
                &mut runtime,
                &mut journal,
                &metrics,
                &healthy,
                &stop,
                None,
                Vec::new(),
            )
            .await;
            if let Some(runtime) = runtime.as_mut() {
                runtime.stop().await;
            }
            result
        });
        let send_control = |kind: &str, data| {
            control
                .send(Ok(Message::Text(
                    protocol::envelope(kind, "session", data).to_string().into(),
                )))
                .unwrap();
        };
        send_control(
            "RECONCILE",
            json!({"attempts":[],"unknown_attempt_action":"cancel"}),
        );
        let heartbeat = tokio::time::timeout(Duration::from_secs(7), frames.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(heartbeat["type"], "HEARTBEAT");
        assert_eq!(heartbeat["runtime_healthy"], true);
        let mut assignment = json!({"worker_id":"PC01","job_id":"job","attempt_id":"attempt","lease_id":"lease","model_id":"tree","model_version":"v1","request":{"workload":"text","input":{"messages":[],"max_tokens":10}},"deadline_at":(chrono::Utc::now()+chrono::Duration::seconds(45)).to_rfc3339(),"lease_seconds":20});
        if let Some(expiry) = expiry {
            assignment["lease_expires_at"] = expiry;
        }
        send_control("JOB_ASSIGN", assignment);
        let failed_closed = match tokio::time::timeout(Duration::from_secs(2), &mut task).await {
            Ok(result) => result.unwrap().is_err(),
            Err(_) => {
                shutdown.cancel();
                task.await.unwrap().unwrap();
                false
            }
        };
        let mut accepted = false;
        while let Ok(frame) = frames.try_recv() {
            accepted |= frame["type"] == "JOB_ACCEPT";
        }
        if !failed_closed || accepted || fixture.root.join("request.started").exists() {
            unsafe_assignments.push(label);
        }
    }
    assert!(
        unsafe_assignments.is_empty(),
        "invalid durable expiries must fail closed before execution: {unsafe_assignments:?}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn completed_attempt_stays_cancellable_until_terminal_write_and_cleanup_ack() {
    use crate::worker::runtime::Runtime;
    use tokio_stream::wrappers::UnboundedReceiverStream;
    let fixture = fixture::Fixture::new("pause-stream").await;
    let healthy = Arc::new(AtomicBool::new(false));
    let mut runtime = Runtime::new(fixture.config.clone(), healthy.clone())
        .await
        .unwrap();
    runtime.prepare("tree", "v1").await.unwrap();
    let loaded = runtime.loaded_models();
    let metrics = watch::channel(Telemetry::sample(&fixture.root).await).1;
    let descendant: i32 = fixture::wait_file(&fixture.root.join("descendant.pid"))
        .await
        .parse()
        .unwrap();
    let journal_path = fixture.root.join("state/operations.sqlite");
    let mut journal = Journal::open(&journal_path).unwrap();
    let (control, source) = mpsc::unbounded_channel();
    let (started, mut frames) = mpsc::unbounded_channel();
    let hold = Arc::new(Hold::default());
    let shutdown = CancellationToken::new();
    let stop = shutdown.clone();
    let config = fixture.config.clone();
    let sink = DelayedSink {
        hold: hold.clone(),
        hold_after: 3,
        sent: 0,
        started,
    };
    let task = tokio::spawn(async move {
        let mut runtime = Some(runtime);
        let result = super::super::registered_session(
            &config,
            "session".into(),
            super::super::SessionClock::new(&chrono::Utc::now().to_rfc3339(), Instant::now())
                .unwrap(),
            Arc::new(zeroize::Zeroizing::new("test-credential".into())),
            sink,
            UnboundedReceiverStream::new(source),
            &mut runtime,
            &mut journal,
            &metrics,
            &healthy,
            &stop,
            None,
            Vec::new(),
        )
        .await;
        if let Some(runtime) = runtime.as_mut() {
            runtime.stop().await;
        }
        result
    });
    let send_control = |kind: &str, data| {
        control
            .send(Ok(Message::Text(
                protocol::envelope(kind, "session", data).to_string().into(),
            )))
            .unwrap()
    };
    send_control(
        "RECONCILE",
        json!({"attempts":[],"unknown_attempt_action":"cancel"}),
    );
    let heartbeat = tokio::time::timeout(Duration::from_secs(7), frames.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(heartbeat["type"], "HEARTBEAT");
    assert_eq!(heartbeat["runtime_healthy"], true);
    send_control("LEASE_RENEW", json!({"leases":[]}));
    send_control(
        "JOB_ASSIGN",
        json!({"worker_id":"PC01","job_id":"job","attempt_id":"attempt","lease_id":"lease","model_id":"tree","model_version":"v1","request":{"workload":"text","input":{"messages":[],"max_tokens":10}},"deadline_at":(chrono::Utc::now()+chrono::Duration::seconds(45)).to_rfc3339(),"lease_seconds":20,"lease_expires_at":(chrono::Utc::now()+chrono::Duration::seconds(20)).to_rfc3339()}),
    );
    let accepted = frames.recv().await.unwrap();
    assert_eq!(accepted["type"], "JOB_ACCEPT");
    assert_eq!(accepted["seq"], 1);
    let token = frames.recv().await.unwrap();
    assert_eq!(token["type"], "TOKEN_BATCH");
    assert_eq!(token["seq"], 2);
    tokio::time::timeout(Duration::from_millis(1500), async {
        loop {
            let connection = rusqlite::Connection::open(&journal_path).unwrap();
            let state: String = connection
                .query_row(
                    "SELECT state FROM attempts WHERE attempt_id='attempt'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            if state == "succeeded" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    // Completion is queued, the execution task has returned, and the writer is
    // still flushing the first token. Cancellation must retain an owner here.
    send_control(
        "JOB_CANCEL",
        json!({"job_id":"job","attempt_id":"attempt","lease_id":"lease"}),
    );
    fixture::assert_process_stopped(descendant).await;
    assert_eq!(*loaded.borrow(), json!([]));
    assert!(frames.try_recv().is_err());
    hold.release();
    let failed = tokio::time::timeout(Duration::from_secs(2), frames.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(failed["type"], "JOB_FAILED");
    assert_eq!(failed["cancelled"], true);
    assert_eq!(failed["seq"], 3);
    assert_eq!(failed["session_id"], "session");
    assert_eq!(failed["attempt_id"], "attempt");
    let next = tokio::time::timeout(Duration::from_secs(6), frames.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        next["type"], "HEARTBEAT",
        "no queued token/success or duplicate cancellation ack may follow"
    );
    shutdown.cancel();
    task.await.unwrap().unwrap();
    let journal = Journal::open(&journal_path).unwrap();
    assert_eq!(journal.next_attempt_sequence("attempt").unwrap(), 4);
}
