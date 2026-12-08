//! Local integration evidence: real master sockets/PostgreSQL and in-process
//! native Rust worker loops. This does not execute deployed OS worker services.
use axum::{
    Extension, Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    middleware,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::{SinkExt, StreamExt};
use ninerouter::{
    cluster::{
        Cluster, protocol,
        signing::{self, Manifest, SignedManifest, SigningService},
    },
    config::Config,
    db::{ApiKey, Database},
    db_pg::PgLivePool,
    routes::AppState,
    worker::{config::WorkerConfig, connection, endpoint_config::EndpointProfile, secrets},
};
use ring::signature::Ed25519KeyPair;
use serde_json::{Value, json};
use std::{
    io::Write,
    net::SocketAddr,
    path::PathBuf,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{sync::watch, task::JoinHandle, time::Instant};
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

const ENDPOINT_CANARY: &str = "fixture-endpoint-auth-never-log";
const BODY_CANARY: &str = "fixture-body-never-log";
const API_KEY: &str = "sk-local-fleet-fixture-never-log";

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);
impl Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
fn logs() -> Logs {
    static LOGS: OnceLock<Logs> = OnceLock::new();
    LOGS.get_or_init(|| {
        let logs = Logs::default();
        let writer = logs.clone();
        tracing::subscriber::set_global_default(
            tracing_subscriber::fmt()
                .without_time()
                .with_ansi(false)
                .with_max_level(tracing::Level::WARN)
                .with_writer(move || writer.clone())
                .finish(),
        )
        .unwrap();
        logs
    })
    .clone()
}

#[derive(Clone, Default)]
struct Endpoint {
    requests: Arc<AtomicUsize>,
    active: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
}
struct ActiveRequest(Arc<AtomicUsize>);
impl Drop for ActiveRequest {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}
async fn models(headers: HeaderMap) -> Response {
    if headers.get("authorization").and_then(|v| v.to_str().ok())
        != Some(&format!("Bearer {ENDPOINT_CANARY}"))
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    Json(json!({"data":[{"id":"fixture-a"},{"id":"fixture-b"}]})).into_response()
}
async fn completion(
    State(state): State<Endpoint>,
    headers: HeaderMap,
    Json(input): Json<Value>,
) -> Response {
    if headers.get("authorization").and_then(|v| v.to_str().ok())
        != Some(&format!("Bearer {ENDPOINT_CANARY}"))
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    state.requests.fetch_add(1, Ordering::SeqCst);
    let active = state.active.fetch_add(1, Ordering::SeqCst) + 1;
    state.peak.fetch_max(active, Ordering::SeqCst);
    let _active = ActiveRequest(state.active.clone());
    let prompt = input["messages"][0]["content"].as_str().unwrap_or_default();
    if prompt == "provider-failure" {
        return (
            StatusCode::BAD_GATEWAY,
            Json(json!({"error":{"message":BODY_CANARY}})),
        )
            .into_response();
    }
    if prompt != "readiness" {
        tokio::time::sleep(Duration::from_secs(3)).await;
    }
    Json(json!({"object":"chat.completion","model":input["model"],"choices":[{"index":0,"message":{"role":"assistant","content":"verified fixture result"},"finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":3,"total_tokens":5}})).into_response()
}

fn state(db: Arc<Database>, config: Arc<Config>) -> AppState {
    let tracker = ninerouter::combo_router::ComboTracker::new();
    AppState {
        db,
        config: config.clone(),
        proxy: Arc::new(ninerouter::proxy::ProxyService::new()),
        original: ninerouter::original::Original::empty(),
        combo_tracker: tracker.clone(),
        token_cache: Default::default(),
        circuit_breaker: tracker.circuit_breakers.clone(),
        console_buffer: Default::default(),
        rate_limiter: Arc::new(ninerouter::ratelimit::RateLimiter::from_config(&config)),
    }
}
fn router(db: Arc<Database>, config: Arc<Config>, cluster: Arc<Cluster>) -> Router {
    let state = state(db, config);
    ninerouter::cluster::api::router(state.clone(), cluster.clone())
        .fallback(|| async { StatusCode::NOT_FOUND })
        .layer(middleware::from_fn_with_state(
            state,
            ninerouter::cluster::gateway::bridge,
        ))
        .layer(Extension(cluster))
}

struct Fleet {
    root: PathBuf,
    db: Arc<Database>,
    config: Arc<Config>,
    pool: Arc<PgLivePool>,
    cluster: Option<Arc<Cluster>>,
    master: JoinHandle<()>,
    address: SocketAddr,
    endpoint: Endpoint,
    endpoint_task: JoinHandle<()>,
    proxy: JoinHandle<()>,
    cut: watch::Sender<u64>,
    worker_url: String,
    workers: Vec<(CancellationToken, JoinHandle<anyhow::Result<()>>)>,
    signing: String,
    logs: Logs,
    submissions: AtomicUsize,
}
impl Fleet {
    async fn new() -> Option<Self> {
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            return None;
        };
        let logs = logs();
        let root =
            std::env::temp_dir().join(format!("forest-native-fleet-{}", protocol::identifier()));
        let config = Arc::new(Config {
            data_dir: root.join("master"),
            ..Default::default()
        });
        let db = Database::open_postgres(&config, &url).unwrap();
        let pool = db.pg_backend().unwrap().cluster_pool();
        db.save_api_key(&ApiKey {
            id: "fleet-key".into(),
            key: API_KEY.into(),
            ..Default::default()
        })
        .unwrap();
        let connection = pool.acquire().await.unwrap();
        connection.client().batch_execute("INSERT INTO users(id)VALUES('fixture-admin'); INSERT INTO user_roles(user_id,role_id)VALUES('fixture-admin','admin')").await.unwrap();
        drop(connection);
        let document = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
        let signing = STANDARD.encode(document.as_ref());
        let cluster = Cluster::with_signing(
            pool.clone(),
            SigningService::new(Some(&signing), None, vec![]).unwrap(),
        );
        cluster.start();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = router(db.clone(), config.clone(), cluster.clone());
        let master = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let endpoint = Endpoint::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint_address = listener.local_addr().unwrap();
        let app = Router::new()
            .route("/v1/models", get(models))
            .route("/v1/chat/completions", post(completion))
            .with_state(endpoint.clone());
        let endpoint_task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let worker_url = format!("ws://{}/ws/v1/workers", listener.local_addr().unwrap());
        let (cut, generation) = watch::channel(0u64);
        // An external byte relay supplies controlled channel loss; it never alters
        // authentication, frames, timing constants or the production WSS policy.
        let proxy = tokio::spawn(async move {
            loop {
                let (mut inbound, _) = listener.accept().await.unwrap();
                let mut generation = generation.clone();
                generation.borrow_and_update();
                tokio::spawn(async move {
                    let Ok(mut outbound) = tokio::net::TcpStream::connect(address).await else {
                        return;
                    };
                    tokio::select! {
                        _ = generation.changed() => (),
                        _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound) => (),
                    }
                });
            }
        });
        let fleet = Self {
            root,
            db,
            config,
            pool,
            cluster: Some(cluster),
            master,
            address,
            endpoint,
            endpoint_task,
            proxy,
            cut,
            worker_url,
            workers: vec![],
            signing,
            logs,
            submissions: AtomicUsize::new(0),
        };
        fleet.ready().await;
        let key = Ed25519KeyPair::from_pkcs8(document.as_ref()).unwrap();
        let mut profiles = Vec::new();
        for suffix in ["a", "b"] {
            let mut profile: EndpointProfile = serde_json::from_value(json!({"model_id":format!("fixture-{suffix}"),"version":"v1","upstream_model":format!("fixture-{suffix}"),"base_url":format!("http://{endpoint_address}/v1"),"credential_file":"config/endpoint.token","capabilities":["chat","chat-stream"],"concurrency":1,"resource_class":"endpoint","manifest_sha256":"a".repeat(64)})).unwrap();
            let manifest: Manifest = serde_json::from_value(json!({"model_id":profile.model_id,"version":"v1","workload":"text","runtime":"openai-compatible","runtime_version":"openai-compatible-v1","min_vram_mb":0,"min_disk_bytes":0,"files":[],"endpoint_profile":profile.metadata().unwrap()})).unwrap();
            profile.manifest_sha256 = manifest.digest().unwrap();
            let signed = SignedManifest {
                signature_b64: STANDARD
                    .encode(key.sign(&signing::canonical(&manifest).unwrap()).as_ref()),
                manifest,
            };
            fleet
                .cluster()
                .register_manifest("fixture-admin", signed)
                .await
                .unwrap();
            profiles.push(profile);
        }
        // Local configuration contains only fixture credentials. Each worker uses
        // its normal protected token exchange, journal, executor and heartbeat.
        for index in 0..3 {
            let worker = format!("fixture-node-{index}");
            let mut config = WorkerConfig::new(
                &worker,
                "wss://fixture.invalid/ws/v1/workers",
                fleet.root.join(&worker),
            )
            .unwrap();
            config.openai_compatible = profiles.clone();
            config.create_layout().unwrap();
            let token = fleet
                .cluster()
                .enroll(&worker, "fixture-admin")
                .await
                .unwrap();
            secrets::store_token(&config.root.join("config/worker.token"), token.as_bytes())
                .unwrap();
            secrets::store_token(
                &config.root.join("config/endpoint.token"),
                ENDPOINT_CANARY.as_bytes(),
            )
            .unwrap();
            std::fs::write(
                config.root.join("config/worker.json"),
                serde_json::to_vec(&config).unwrap(),
            )
            .unwrap();
        }
        Some(fleet)
    }
    fn cluster(&self) -> &Arc<Cluster> {
        self.cluster.as_ref().unwrap()
    }
    async fn ready(&self) {
        tokio::time::timeout(Duration::from_secs(12), async {
            while !self.cluster().is_ready() {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("master must acquire real PostgreSQL ownership");
    }
    async fn start_workers(&mut self) {
        for index in 0..3 {
            let config = WorkerConfig::load(
                &self
                    .root
                    .join(format!("fixture-node-{index}/config/worker.json")),
            )
            .unwrap();
            let stop = CancellationToken::new();
            let stopped = stop.clone();
            let url = self.worker_url.clone();
            self.workers.push((
                stop,
                tokio::spawn(
                    async move { connection::run_loopback_test(config, &url, stopped).await },
                ),
            ));
        }
        self.online().await;
    }
    async fn online(&self) {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Ok(workers) = self.cluster().workers(None).await {
                    if workers.len() == 3
                        && workers.iter().all(|worker| {
                            worker["status"] == "online" && worker["runtime_healthy"] == true
                        })
                    {
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        })
        .await
        .expect("three native workers must register and heartbeat healthy");
    }
    async fn request(&self, path: &str, body: Value) -> reqwest::Response {
        reqwest::Client::new()
            .post(format!("http://{}{path}", self.address))
            .bearer_auth(API_KEY)
            .json(&body)
            .send()
            .await
            .unwrap()
    }
    async fn submit(&self, suffix: &str, prompt: &str) -> Value {
        // Independent principals exercise fleet concurrency without changing the
        // production per-user quota (four concurrent jobs by default).
        let id = format!(
            "fleet-job-{}",
            self.submissions.fetch_add(1, Ordering::SeqCst)
        );
        let key = format!("{API_KEY}-{id}");
        self.db
            .save_api_key(&ApiKey {
                id: id.clone(),
                key: key.clone(),
                ..Default::default()
            })
            .unwrap();
        let response = reqwest::Client::new().post(format!("http://{}/v1/jobs",self.address)).bearer_auth(key).json(&json!({"model_id":format!("fixture-{suffix}"),"model_version":"v1","workload":"text","deadline_seconds":120,"input":{"messages":[{"role":"user","content":prompt}],"max_tokens":16}})).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let mut job: Value = response.json().await.unwrap();
        job["_fixture_actor"] = json!(format!("api-key:{id}"));
        job
    }
    async fn jobs_done(&self, jobs: &[Value], expected_attempts: usize) {
        tokio::time::timeout(Duration::from_secs(55), async {
            loop {
                let mut done = true;
                for job in jobs {
                    let current = self.cluster().job(job["_fixture_actor"].as_str().unwrap(), job["id"].as_str().unwrap()).await.unwrap();
                    if matches!(current["status"].as_str(), Some("FAILED" | "CANCELLED")) { panic!("unexpected terminal job: {current}"); }
                    done &= current["status"] == "SUCCEEDED";
                }
                let connection = self.pool.acquire().await.unwrap();
                let over_capacity:bool = connection.client().query_one("SELECT EXISTS(SELECT 1 FROM resource_leases WHERE released_at IS NULL AND expires_at>now() GROUP BY worker_id HAVING sum(slots_reserved)>1)", &[]).await.unwrap().get(0);
                assert!(!over_capacity, "single-slot worker cannot overlap live leases");
                drop(connection);
                if done { break; }
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        }).await.expect("all fixture jobs must finish inside original finite budgets");
        for job in jobs {
            let current = self
                .cluster()
                .job(
                    job["_fixture_actor"].as_str().unwrap(),
                    job["id"].as_str().unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                current["result_json"]["model"],
                format!("cluster/{}@v1", job["model_id"].as_str().unwrap())
            );
            assert_eq!(
                current["attempts"].as_array().unwrap().len(),
                expected_attempts
            );
            let events = self
                .cluster()
                .events(job["id"].as_str().unwrap(), 0)
                .await
                .unwrap();
            assert!(
                !events.is_empty(),
                "job event list must be nonempty before contiguity checks"
            );
            let attempts = current["attempts"].as_array().unwrap();
            for attempt in attempts {
                let seq: Vec<_> = events
                    .iter()
                    .filter(|event| event["attempt_id"] == attempt["attempt_id"])
                    .map(|event| event["seq"].as_i64().unwrap())
                    .collect();
                assert!(
                    !seq.is_empty(),
                    "attempt event list must be nonempty before contiguity checks"
                );
                assert!(
                    seq.iter()
                        .enumerate()
                        .all(|(index, seq)| *seq == index as i64 + 1),
                    "durable attempt events must be contiguous"
                );
            }
        }
    }
    async fn session_count(&self) -> i64 {
        self.pool
            .acquire()
            .await
            .unwrap()
            .client()
            .query_one(
                "SELECT count(*) FROM worker_sessions WHERE worker_id LIKE 'fixture-node-%'",
                &[],
            )
            .await
            .unwrap()
            .get(0)
    }
    async fn restart(&mut self) {
        self.master.abort();
        let _ = (&mut self.master).await;
        self.cut.send_modify(|epoch| *epoch += 1);
        drop(self.cluster.take());
        let cluster = Cluster::with_signing(
            self.pool.clone(),
            SigningService::new(Some(&self.signing), None, vec![]).unwrap(),
        );
        cluster.start();
        let listener = tokio::net::TcpListener::bind(self.address).await.unwrap();
        let app = router(self.db.clone(), self.config.clone(), cluster.clone());
        self.master = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        self.cluster = Some(cluster);
        self.ready().await;
    }
    async fn close(mut self) {
        for (stop, _) in &self.workers {
            stop.cancel();
        }
        for (_, task) in self.workers.drain(..) {
            tokio::time::timeout(Duration::from_secs(6), task)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        }
        self.master.abort();
        self.proxy.abort();
        self.endpoint_task.abort();
        let _ = (&mut self.master).await;
        self.cut.send_modify(|epoch| *epoch += 1);
        let master = Arc::downgrade(self.cluster());
        drop(self.cluster.take());
        // Upgraded axum sockets outlive the listener. Their final disconnect
        // transaction and the weak scheduler must finish before schema DDL.
        tokio::time::timeout(Duration::from_secs(8), async {
            while master.upgrade().is_some() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("master connections must drain before dropping the test schema");
        let connection = self.pool.acquire().await.unwrap();
        connection
            .client()
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS \"{}\" CASCADE",
                self.pool.config().schema.as_ref().unwrap()
            ))
            .await
            .unwrap();
        std::fs::remove_dir_all(&self.root).unwrap();
    }
}
impl Drop for Fleet {
    fn drop(&mut self) {
        for (stop, task) in &self.workers {
            stop.cancel();
            task.abort();
        }
        self.master.abort();
        self.proxy.abort();
        self.endpoint_task.abort();
    }
}

#[tokio::test]
async fn actual_master_three_native_workers_six_jobs_channel_loss_and_inflight_restart() {
    let Some(mut fleet) = Fleet::new().await else {
        return;
    };
    fleet.start_workers().await;
    assert_eq!(fleet.session_count().await, 3);
    let started = Instant::now();
    let mut jobs = Vec::new();
    for index in 0..6 {
        jobs.push(
            fleet
                .submit(
                    if index % 2 == 0 { "a" } else { "b" },
                    "three-second-fixture",
                )
                .await,
        );
    }
    fleet.jobs_done(&jobs, 1).await;
    assert_eq!(
        fleet.session_count().await,
        3,
        "healthy workload cannot reconnect"
    );
    let connection = fleet.pool.acquire().await.unwrap();
    let row = connection.client().query_one("SELECT count(DISTINCT worker_id),count(*),count(*)FILTER(WHERE error_reason IS NOT NULL) FROM job_attempts", &[]).await.unwrap();
    assert_eq!(
        (
            row.get::<_, i64>(0),
            row.get::<_, i64>(1),
            row.get::<_, i64>(2)
        ),
        (3, 6, 0)
    );
    assert!(
        fleet.endpoint.peak.load(Ordering::SeqCst) >= 3,
        "fixture must actually overlap three native requests"
    );
    let overlap:bool = connection.client().query_one("SELECT EXISTS(SELECT 1 FROM job_attempts a JOIN job_attempts b ON a.worker_id=b.worker_id AND a.attempt_id<b.attempt_id WHERE a.started_at<b.ended_at AND b.started_at<a.ended_at)",&[]).await.unwrap().get(0);
    assert!(!overlap, "durable attempt intervals must respect one slot");
    let expired_leases: i64 = connection.client().query_one("SELECT count(*) FROM resource_leases WHERE worker_id LIKE 'fixture-node-%' AND released_at IS NULL AND expires_at <= now()", &[]).await.unwrap().get(0);
    assert_eq!(
        expired_leases, 0,
        "fleet run leaves no expired active lease"
    );
    drop(connection);
    println!(
        "LOCAL_FLEET_CONCURRENCY workers=3 profiles=2 jobs=6 attempts=6 extra_attempts=0 unexpected_reconnects=0 expired_leases={} max_worker_slots=1 fixture_peak={} elapsed_ms={}",
        expired_leases,
        fleet.endpoint.peak.load(Ordering::SeqCst),
        started.elapsed().as_millis()
    );

    fleet.cut.send_modify(|epoch| *epoch += 1);
    tokio::time::timeout(Duration::from_secs(20), async {
        while fleet.session_count().await < 6 {
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .unwrap();
    fleet.online().await;
    let recovered = fleet.submit("b", "channel-recovered").await;
    fleet.jobs_done(&[recovered], 1).await;
    assert_eq!(fleet.session_count().await, 6);
    println!("LOCAL_FLEET_CHANNEL_LOSS recovered_workers=3 subsequent_job=SUCCEEDED attempts=1");

    let interrupted = fleet.submit("a", "restart-inflight").await;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let job = fleet
                .cluster()
                .job(
                    interrupted["_fixture_actor"].as_str().unwrap(),
                    interrupted["id"].as_str().unwrap(),
                )
                .await
                .unwrap();
            if job["status"] == "RUNNING" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let restarted = Instant::now();
    fleet.restart().await;
    fleet.online().await;
    fleet.jobs_done(&[interrupted.clone()], 2).await;
    let job = fleet
        .cluster()
        .job(
            interrupted["_fixture_actor"].as_str().unwrap(),
            interrupted["id"].as_str().unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(job["attempts"][0]["status"], "INTERRUPTED");
    assert_eq!(job["attempts"][1]["status"], "SUCCEEDED");
    assert_eq!(job["max_attempts"], 3);
    assert_eq!(fleet.session_count().await, 9);
    assert!(restarted.elapsed() < Duration::from_secs(55));
    println!(
        "LOCAL_FLEET_MASTER_RESTART interrupted_retry=SUCCEEDED attempts=2 existing_attempt_budget=3 elapsed_ms={}",
        restarted.elapsed().as_millis()
    );
    let logs = String::from_utf8(fleet.logs.0.lock().unwrap().clone()).unwrap();
    assert!(logs.contains("side=\"master\"") && logs.contains("side=\"worker\""));
    assert!(logs.contains("transport_failure") || logs.contains("remote_eof"));
    for canary in [
        ENDPOINT_CANARY,
        BODY_CANARY,
        API_KEY,
        "fixture.invalid",
        "127.0.0.1",
        "three-second-fixture",
    ] {
        assert!(!logs.contains(canary), "diagnostics leaked {canary}");
    }
    fleet.close().await;
}

#[tokio::test]
async fn actual_admission_rejects_wrong_workloads_before_jobs_and_keeps_unavailability_503() {
    let Some(mut fleet) = Fleet::new().await else {
        return;
    };
    let before = fleet.endpoint.requests.load(Ordering::SeqCst);
    for workload in ["image", "video", "embedding"] {
        let response = fleet.request("/v1/jobs", json!({"model_id":"fixture-a","model_version":"v1","workload":workload,"input":{"input":"test","messages":[{"role":"user","content":BODY_CANARY}]}})).await;
        assert_eq!(
            response.status(),
            StatusCode::BAD_REQUEST,
            "direct {workload}"
        );
    }
    for (path, body) in [
        (
            "/v1/images/generations",
            json!({"model":"cluster/fixture-a@v1","prompt":BODY_CANARY}),
        ),
        (
            "/v1/videos/generations",
            json!({"model":"cluster/fixture-a@v1","prompt":BODY_CANARY}),
        ),
        (
            "/v1/embeddings",
            json!({"model":"cluster/fixture-a@v1","input":BODY_CANARY}),
        ),
    ] {
        assert_eq!(
            fleet.request(path, body).await.status(),
            StatusCode::BAD_REQUEST,
            "gateway {path}"
        );
    }
    let connection = fleet.pool.acquire().await.unwrap();
    let row = connection
        .client()
        .query_one(
            "SELECT (SELECT count(*) FROM jobs),(SELECT count(*) FROM job_attempts)",
            &[],
        )
        .await
        .unwrap();
    assert_eq!((row.get::<_, i64>(0), row.get::<_, i64>(1)), (0, 0));
    drop(connection);
    assert_eq!(
        fleet.endpoint.requests.load(Ordering::SeqCst),
        before,
        "unsupported work cannot reach endpoint"
    );
    let response = fleet
        .request(
            "/v1/jobs",
            json!({"model_id":"missing-model","model_version":"v1","workload":"text","input":{}}),
        )
        .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    fleet.start_workers().await;
    let supported = fleet.submit("a", "supported-text").await;
    fleet.jobs_done(&[supported], 1).await;
    // Kill precisely the isolated schema's retained advisory-lock connection,
    // leaving the shared PostgreSQL fixture and other tests untouched.
    let connection = fleet.pool.acquire().await.unwrap();
    let pid:i32=connection.client().query_one("SELECT pid FROM pg_locks WHERE locktype='advisory' AND granted AND objsubid=1 AND classid=((hashtextextended('forest-master:'||current_database()||':'||current_schema(),0)>>32)&4294967295)::oid AND objid=(hashtextextended('forest-master:'||current_database()||':'||current_schema(),0)&4294967295)::oid",&[]).await.unwrap().get(0);
    assert!(
        connection
            .client()
            .query_one("SELECT pg_terminate_backend($1)", &[&pid])
            .await
            .unwrap()
            .get::<_, bool>(0)
    );
    drop(connection);
    tokio::time::timeout(Duration::from_secs(5), async {
        while fleet.cluster().is_ready() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        fleet
            .request(
                "/v1/jobs",
                json!({"model_id":"fixture-a","model_version":"v1","workload":"text","input":{}})
            )
            .await
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        reqwest::get(format!("http://{}/ready", fleet.address))
            .await
            .unwrap()
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    fleet.ready().await;
    fleet.online().await;
    let recovered = fleet.submit("b", "database-recovered").await;
    fleet.jobs_done(&[recovered], 1).await;
    let text = String::from_utf8(fleet.logs.0.lock().unwrap().clone()).unwrap();
    assert!(
        text.contains("master_recovery"),
        "owning socket must classify database recovery"
    );
    for canary in [
        ENDPOINT_CANARY,
        BODY_CANARY,
        API_KEY,
        "fixture.invalid",
        "127.0.0.1",
    ] {
        assert!(!text.contains(canary));
    }
    println!(
        "LOCAL_ADMISSION wrong_workloads=6 client_status=400 created_jobs=0 endpoint_requests=0 unavailable_status=503 db_connection_loss=503 db_recovery=PASS supported_text=PASS"
    );
    fleet.close().await;
}

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;
async fn manual(fleet: &Fleet, worker: &str) -> (Socket, String) {
    let token = fleet
        .cluster()
        .enroll(worker, "fixture-admin")
        .await
        .unwrap();
    let (mut socket, _) =
        tokio_tungstenite::connect_async(format!("ws://{}/ws/v1/workers", fleet.address))
            .await
            .unwrap();
    socket
        .send(Message::Text(
            protocol::envelope("AUTH", "", json!({"worker_id":worker,"token":token}))
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let welcome = socket.next().await.unwrap().unwrap();
    let welcome = protocol::Frame::decode_master(welcome.to_text().unwrap()).unwrap();
    (socket, welcome.session_id)
}
async fn closed(socket: &mut Socket) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(frame) = socket.next().await {
            if frame.is_err() || frame.unwrap().is_close() {
                break;
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn session_diagnostics_distinguish_protocol_close_database_and_runtime_without_payloads() {
    let Some(fleet) = Fleet::new().await else {
        return;
    };
    let (mut malformed, _) = manual(&fleet, "diagnostic-malformed").await;
    malformed
        .send(Message::Text(
            format!("invalid:{BODY_CANARY}:{ENDPOINT_CANARY}:https://fixture.invalid/").into(),
        ))
        .await
        .unwrap();
    closed(&mut malformed).await;
    let (mut remote, _) = manual(&fleet, "diagnostic-close").await;
    remote
        .close(Some(tokio_tungstenite::tungstenite::protocol::CloseFrame {
            code: tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Normal,
            reason: BODY_CANARY.into(),
        }))
        .await
        .unwrap();
    closed(&mut remote).await;
    let (mut rejected, session) = manual(&fleet, "diagnostic-rejected").await;
    rejected
        .send(Message::Text(
            protocol::envelope("HEARTBEAT", &session, json!({"payload":BODY_CANARY}))
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    closed(&mut rejected).await;
    let (mut stale, _) = manual(&fleet, "diagnostic-stale").await;
    stale
        .send(Message::Text(
            protocol::envelope("HEARTBEAT", "wrong-session", json!({"payload":BODY_CANARY}))
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    closed(&mut stale).await;
    let (mut database, session) = manual(&fleet, "diagnostic-database").await;
    database.send(Message::Text(protocol::envelope("REGISTER",&session,json!({"models":[],"capacity":1,"disk_free_bytes":10000,"vram_total_mb":0,"vram_free_mb":0,"runtime_healthy":true})).to_string().into())).await.unwrap();
    assert_eq!(
        protocol::Frame::decode_master(database.next().await.unwrap().unwrap().to_text().unwrap())
            .unwrap()
            .kind,
        "RECONCILE"
    );
    let connection = fleet.pool.acquire().await.unwrap();
    connection.client().batch_execute(&format!("CREATE FUNCTION diagnostic_db_failure() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION '{BODY_CANARY} {ENDPOINT_CANARY}'; END $$; CREATE TRIGGER diagnostic_db_failure BEFORE UPDATE ON workers FOR EACH ROW WHEN(NEW.id='diagnostic-database' AND NEW.status='online') EXECUTE FUNCTION diagnostic_db_failure()")).await.unwrap();
    database
        .send(Message::Text(
            protocol::envelope("HEARTBEAT", &session, json!({"runtime_healthy":true}))
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    closed(&mut database).await;
    connection
        .client()
        .batch_execute(
            "DROP TRIGGER diagnostic_db_failure ON workers; DROP FUNCTION diagnostic_db_failure()",
        )
        .await
        .unwrap();
    drop(connection);
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let text = String::from_utf8(fleet.logs.0.lock().unwrap().clone()).unwrap();
            if [
                "diagnostic-malformed",
                "diagnostic-close",
                "diagnostic-rejected",
                "diagnostic-stale",
                "diagnostic-database",
            ]
            .iter()
            .all(|worker| {
                text.lines().any(|line| {
                    line.contains(worker) && line.contains("Forest control session terminated")
                })
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let text = String::from_utf8(fleet.logs.0.lock().unwrap().clone()).unwrap();
    for (worker, reason) in [
        ("diagnostic-malformed", "malformed_frame"),
        ("diagnostic-close", "remote_close"),
        ("diagnostic-rejected", "application_rejected"),
        ("diagnostic-stale", "stale_frame"),
        ("diagnostic-database", "database_failure"),
    ] {
        let records: Vec<_> = text
            .lines()
            .filter(|line| {
                line.contains(worker) && line.contains("Forest control session terminated")
            })
            .collect();
        assert_eq!(
            records.len(),
            1,
            "one bounded termination record per master session"
        );
        assert!(records[0].contains(reason));
    }
    for canary in [
        ENDPOINT_CANARY,
        BODY_CANARY,
        API_KEY,
        "fixture.invalid",
        "https://",
    ] {
        assert!(!text.contains(canary), "diagnostics leaked {canary}");
    }

    // Deliberately malformed master output exercises the native worker's owning
    // decoder. The real-master tests above cover its authenticated session path.
    let config = WorkerConfig::new(
        "diagnostic-worker",
        "wss://fixture.invalid/ws/v1/workers",
        fleet.root.join("diagnostic-worker"),
    )
    .unwrap();
    config.create_layout().unwrap();
    secrets::store_token(
        &config.root.join("config/worker.token"),
        ENDPOINT_CANARY.as_bytes(),
    )
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws/v1/workers", listener.local_addr().unwrap());
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let worker =
        tokio::spawn(async move { connection::run_loopback_test(config, &url, stopped).await });
    let (socket, _) = listener.accept().await.unwrap();
    let mut socket = tokio_tungstenite::accept_async(socket).await.unwrap();
    assert_eq!(
        protocol::Frame::decode(socket.next().await.unwrap().unwrap().to_text().unwrap())
            .unwrap()
            .kind,
        "AUTH"
    );
    socket
        .send(Message::Text(
            protocol::envelope(
                "AUTH_OK",
                &format!("unsafe\n{BODY_CANARY}"),
                json!({"worker_id":"diagnostic-worker","heartbeat_seconds":5,"stale_seconds":20}),
            )
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    assert_eq!(
        protocol::Frame::decode(socket.next().await.unwrap().unwrap().to_text().unwrap())
            .unwrap()
            .kind,
        "REGISTER"
    );
    socket
        .send(Message::Text(
            format!("invalid {ENDPOINT_CANARY} {BODY_CANARY}").into(),
        ))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let text = String::from_utf8(fleet.logs.0.lock().unwrap().clone()).unwrap();
            if text.lines().any(|line| {
                line.contains("worker=\"diagnostic-worker\"") && line.contains("malformed_frame")
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(4), worker)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let text = String::from_utf8(fleet.logs.0.lock().unwrap().clone()).unwrap();
    let record = text
        .lines()
        .find(|line| {
            line.contains("worker=\"diagnostic-worker\"") && line.contains("malformed_frame")
        })
        .unwrap();
    assert!(record.contains("session=\"-\""));
    for canary in [
        ENDPOINT_CANARY,
        BODY_CANARY,
        API_KEY,
        "fixture.invalid",
        "https://",
    ] {
        assert!(!text.contains(canary));
    }
    println!(
        "LOCAL_DIAGNOSTICS master=malformed_frame,remote_close,application_rejected,stale_frame,database_failure worker=malformed_frame unsafe_peer_id=omitted raw_fixture_canaries=0"
    );
    fleet.close().await;
}

#[tokio::test]
async fn native_job_failure_uses_fixed_category_without_provider_error_body() {
    let Some(mut fleet) = Fleet::new().await else {
        return;
    };
    fleet.start_workers().await;
    let job = fleet.submit("a", "provider-failure").await;
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            let current = fleet
                .cluster()
                .job(
                    job["_fixture_actor"].as_str().unwrap(),
                    job["id"].as_str().unwrap(),
                )
                .await
                .unwrap();
            if current["status"] == "FAILED" {
                assert_eq!(current["attempts"].as_array().unwrap().len(), 3);
                assert_eq!(current["max_attempts"], 3);
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let events = fleet
        .cluster()
        .events(job["id"].as_str().unwrap(), 0)
        .await
        .unwrap();
    let failures: Vec<_> = events
        .iter()
        .filter(|event| {
            event["event_type"] == "status"
                && event["payload_json"]["status"] == "INTERRUPTED"
                && !event["attempt_id"].is_null()
        })
        .collect();
    assert_eq!(failures.len(), 3);
    assert!(
        failures
            .iter()
            .all(|event| event["payload_json"]["error_code"] == "runtime_failed")
    );
    let text = String::from_utf8(fleet.logs.0.lock().unwrap().clone()).unwrap();
    assert!(text.lines().any(
        |line| line.contains("Forest job execution failed") && line.contains("runtime_failed")
    ));
    for canary in [
        ENDPOINT_CANARY,
        BODY_CANARY,
        API_KEY,
        "fixture.invalid",
        "127.0.0.1",
    ] {
        assert!(!text.contains(canary));
    }
    println!(
        "LOCAL_RUNTIME_FAILURE code=runtime_failed raw_provider_body=absent raw_fixture_canaries=0"
    );
    fleet.close().await;
}
