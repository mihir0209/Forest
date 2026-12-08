use axum::{body::Body, http::Request};
use futures_util::{SinkExt, StreamExt};
use ninerouter::{
    cluster::Cluster,
    config::Config,
    db::{ApiKey, Database},
    routes::AppState,
};
use serde_json::{Value, json};
use std::sync::Arc;
use tower::ServiceExt;

#[tokio::test]
async fn cancelled_pool_acquisition_closes_owned_runtime_connect_task() {
    use tokio::io::AsyncReadExt;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (connected, ready) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buffer = [0u8; 1024];
        assert!(socket.read(&mut buffer).await.unwrap() > 0);
        connected.send(()).unwrap();
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(2), socket.read(&mut buffer))
                .await
                .expect("cancelled acquire must close an unfinished PostgreSQL handshake")
                .unwrap(),
            0
        );
    });
    let pool = ninerouter::db_pg::PgLivePool::new(
        ninerouter::db_pg::PgConfig::new(
            &format!("postgres://forest@{address}/postgres?sslmode=disable"),
            None,
            false,
            Some(2),
        )
        .unwrap(),
    )
    .unwrap();
    let acquiring_pool = pool.clone();
    let acquire = tokio::spawn(async move { acquiring_pool.acquire().await });
    ready.await.unwrap();
    acquire.abort();
    assert!(matches!(acquire.await,Err(error) if error.is_cancelled()));
    server.await.unwrap();
}

#[test]
fn pooled_database_driver_outlives_an_idle_caller_runtime() {
    let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
        return;
    };
    let pool = ninerouter::db_pg::PgLivePool::new(
        ninerouter::db_pg::PgConfig::new(&url, None, false, Some(2)).unwrap(),
    )
    .unwrap();
    let caller = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    caller.block_on(async {
        let connection = pool.acquire().await.unwrap();
        connection.client().simple_query("SELECT 1").await.unwrap();
    });
    let (sender, receiver) = std::sync::mpsc::channel();
    let background = {
        let pool = pool.clone();
        std::thread::spawn(move || {
            let result = pool
                .query("SELECT 42::bigint".into(), vec![])
                .map(|rows| rows[0].get::<_, i64>(0));
            sender.send(result).unwrap();
        })
    };
    let result = receiver.recv_timeout(std::time::Duration::from_secs(2));
    if result.is_err() {
        caller.block_on(async { tokio::time::sleep(std::time::Duration::from_millis(100)).await });
    }
    background.join().unwrap();
    assert_eq!(
        result
            .expect("pooled client must make progress without driving its caller runtime")
            .unwrap(),
        42
    );
    drop(caller);
    assert_eq!(
        pool.query("SELECT 43::bigint".into(), vec![]).unwrap()[0].get::<_, i64>(0),
        43,
        "pooled connection must survive shutdown of the original caller runtime"
    );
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

fn request(path: &str, value: Value, key: Option<&str>) -> Request<Body> {
    let mut builder = Request::post(path).header("content-type", "application/json");
    if let Some(key) = key {
        builder = builder.header("authorization", format!("Bearer {key}"));
    }
    builder.body(Body::from(value.to_string())).unwrap()
}

#[tokio::test]
async fn cluster_namespace_requires_explicit_auth_and_never_legacy_dashboard_fallback() {
    let db = Database::open_in_memory().unwrap();
    db.save_api_key(&ApiKey {
        id: "gateway".into(),
        key: "sk-gateway".into(),
        ..Default::default()
    })
    .unwrap();
    let router = ninerouter::routes::create_router(state(db, Arc::new(Config::default())));
    let value = json!({"model":"cluster/exact@1","messages":[{"role":"user","content":"hello"}]});
    let anonymous = router
        .clone()
        .oneshot(request(
            "/api/dashboard/chat/completions",
            value.clone(),
            None,
        ))
        .await
        .unwrap();
    assert_eq!(anonymous.status(), 401);
    for path in ["/v1/chat/completions", "/api/dashboard/chat/completions"] {
        let response = router
            .clone()
            .oneshot(request(path, value.clone(), Some("sk-gateway")))
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            503,
            "{path} must fail closed without PostgreSQL"
        );
    }
}

#[tokio::test]
async fn unowned_requests_preserve_body_headers_extensions_and_configured_limits() {
    let db = Database::open_in_memory().unwrap();
    db.save_api_key(&ApiKey {
        id: "gateway".into(),
        key: "sk-gateway".into(),
        ..Default::default()
    })
    .unwrap();
    let mut config = Config::default();
    config.server.max_body_mb = 1;
    let state = state(db, Arc::new(config));
    let router = axum::Router::new()
        .route(
            "/v1/chat/completions",
            axum::routing::post(
                |headers: axum::http::HeaderMap,
                 axum::Extension(marker): axum::Extension<&'static str>,
                 bytes: axum::body::Bytes| async move {
                    if let Some(original) = headers.get("x-original") {
                        assert_eq!(original, "preserved");
                    }
                    assert_eq!(marker, "extension");
                    bytes
                },
            ),
        )
        .layer(axum::middleware::from_fn_with_state(
            state,
            ninerouter::cluster::gateway::bridge,
        ))
        .layer(axum::Extension(Cluster::new(None)))
        .layer(axum::Extension("extension"));
    for body in [
        "{ \"model\" : \"provider/external\", \"messages\" : [] }",
        "{ malformed JSON",
    ] {
        let request = Request::post("/v1/chat/completions")
            .header("x-original", "preserved")
            .body(Body::from(body))
            .unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(
            axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap()
                .as_ref(),
            body.as_bytes()
        );
    }
    let bare_model = json!({"model":"exact","messages":[]});
    let response = router
        .clone()
        .oneshot(request(
            "/v1/chat/completions",
            bare_model.clone(),
            Some("sk-gateway"),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap()
            .as_ref(),
        bare_model.to_string().as_bytes()
    );
    let explicit_cluster = json!({"model":"cluster/exact@missing","messages":[]});
    let response = router
        .clone()
        .oneshot(request(
            "/v1/chat/completions",
            explicit_cluster.clone(),
            Some("sk-gateway"),
        ))
        .await
        .unwrap();
    assert_ne!(
        response.status(),
        200,
        "explicit unavailable cluster identity must not fall back"
    );
    assert_ne!(
        axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap()
            .as_ref(),
        explicit_cluster.to_string().as_bytes()
    );
    let response = router
        .oneshot(
            Request::post("/v1/chat/completions")
                .body(Body::from(vec![b' '; 1_048_577]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 413);
}

#[tokio::test]
async fn heartbeat_loaded_identity_controls_headroom_and_unload_transactionally() {
    let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
        return;
    };
    let root = std::env::temp_dir().join(format!(
        "forest-gateway-{}",
        chrono::Utc::now().timestamp_nanos_opt().unwrap()
    ));
    std::fs::create_dir_all(&root).unwrap();
    let config = Config {
        data_dir: root.clone(),
        ..Default::default()
    };
    let db = Database::open_postgres(&config, &url).unwrap();
    let pool = db.pg_backend().unwrap().cluster_pool();
    let cluster = Cluster::new(Some(pool.clone()));
    cluster.recover().await.unwrap();
    let connection = pool.acquire().await.unwrap();
    connection.client().batch_execute("INSERT INTO model_versions(id,model_id,version,workload,runtime,manifest_json,manifest_sha256,signature_b64,min_vram_mb,min_disk_bytes,runtime_version) VALUES('m1','exact','1','text','llama.cpp','{\"execution_vram_mb\":1024}','sha256','signature',28672,10,'r1')").await.unwrap();
    let enrollment = cluster.enroll("PC01", "admin").await.unwrap();
    let auth = cluster.connect_worker("PC01", &enrollment).await.unwrap();
    let identity = json!({"model_id":"exact","version":"1","manifest_sha256":"sha256","runtime_version":"r1","verified":true,"is_loaded":true});
    let mut cold = identity.clone();
    cold["is_loaded"] = json!(false);
    cluster.register("PC01", &auth.session_id, &json!({"models":[cold],"vram_total_mb":32768,"vram_free_mb":4096,"disk_free_bytes":10000,"capacity":2,"runtime_healthy":false})).await.unwrap();
    let job = cluster.submit("owner", None, &json!({"model_id":"exact","model_version":"1","workload":"text","input":{"messages":[]}})).await.unwrap();
    assert!(cluster.reserve().await.unwrap().is_none());
    cluster
        .heartbeat(
            "PC01",
            &auth.session_id,
            &json!({"vram_free_mb":4096,"runtime_healthy":true,"loaded_models":[identity.clone()]}),
        )
        .await
        .unwrap();
    let assigned = cluster
        .reserve()
        .await
        .unwrap()
        .expect("loaded weights need only approved execution headroom");
    assert_eq!(assigned["job_id"], job["id"]);
    let row = connection.client().query_one("SELECT w.vram_free_mb,l.vram_mb_reserved FROM workers w JOIN resource_leases l ON l.worker_id=w.id WHERE w.id='PC01' AND l.released_at IS NULL", &[]).await.unwrap();
    assert_eq!(row.get::<_, i64>(0), 4096);
    assert_eq!(row.get::<_, i64>(1), 1024);
    db.save_api_key(&ApiKey {
        id: "catalogue".into(),
        key: "sk-catalogue".into(),
        ..Default::default()
    })
    .unwrap();
    let app_state = state(db.clone(), Arc::new(config.clone()));
    let active = axum::Router::new()
        .route(
            "/v1/models",
            axum::routing::get(ninerouter::routes::models_handler),
        )
        .with_state(app_state.clone())
        .layer(axum::middleware::from_fn_with_state(
            app_state.clone(),
            ninerouter::cluster::gateway::bridge,
        ))
        .layer(axum::Extension(cluster.clone()));
    let standby = ninerouter::routes::create_router(app_state);
    async fn available(router: &axum::Router) -> bool {
        let response = router
            .clone()
            .oneshot(
                Request::get("/v1/models")
                    .header("authorization", "Bearer sk-catalogue")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        let body: Value = serde_json::from_slice(
            &axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        body["data"]
            .as_array()
            .unwrap()
            .iter()
            .find(|model| model["id"] == "cluster/exact@1")
            .unwrap()["available"]
            .as_bool()
            .unwrap()
    }
    assert!(
        available(&active).await,
        "the owning Master has healthy loaded capacity"
    );
    assert!(
        available(&standby).await,
        "standby availability must use durable active Master authority"
    );
    for (ineligible, restore) in [
        (
            "UPDATE cluster_master SET renewed_at=now()-interval '21 seconds'",
            "UPDATE cluster_master SET renewed_at=now()",
        ),
        (
            "UPDATE worker_sessions SET master_id='former-master'",
            "UPDATE worker_sessions SET master_id=(SELECT owner_id FROM cluster_master WHERE singleton)",
        ),
        (
            "UPDATE worker_sessions SET status='disconnected'",
            "UPDATE worker_sessions SET status='active'",
        ),
        (
            "UPDATE worker_sessions SET registered=false",
            "UPDATE worker_sessions SET registered=true",
        ),
        (
            "UPDATE worker_credentials SET revoked_at=now()",
            "UPDATE worker_credentials SET revoked_at=NULL",
        ),
        (
            "UPDATE workers SET last_heartbeat_at=now()-interval '21 seconds'",
            "UPDATE workers SET last_heartbeat_at=now()",
        ),
        (
            "UPDATE workers SET status='offline'",
            "UPDATE workers SET status='online'",
        ),
        (
            "UPDATE workers SET runtime_healthy=false",
            "UPDATE workers SET runtime_healthy=true",
        ),
        (
            "UPDATE workers SET drained=true",
            "UPDATE workers SET drained=false",
        ),
        (
            "UPDATE workers SET disk_free_bytes=0",
            "UPDATE workers SET disk_free_bytes=10000",
        ),
        (
            "UPDATE worker_models SET verified_at=NULL",
            "UPDATE worker_models SET verified_at=now()",
        ),
        (
            "UPDATE worker_models SET state='installed'",
            "UPDATE worker_models SET state='active'",
        ),
        (
            "UPDATE worker_models SET is_loaded=false",
            "UPDATE worker_models SET is_loaded=true",
        ),
        (
            "UPDATE resource_leases SET slots_reserved=2",
            "UPDATE resource_leases SET slots_reserved=1",
        ),
        (
            "UPDATE resource_leases SET vram_mb_reserved=4096",
            "UPDATE resource_leases SET vram_mb_reserved=1024",
        ),
    ] {
        connection.client().batch_execute(ineligible).await.unwrap();
        assert!(
            !available(&standby).await,
            "standby catalogue must fail closed: {ineligible}"
        );
        connection.client().batch_execute(restore).await.unwrap();
        assert!(available(&standby).await, "restored eligibility: {restore}");
    }

    let mut invalid = identity.clone();
    invalid["manifest_sha256"] = json!("wrong");
    assert!(
        cluster
            .heartbeat(
                "PC01",
                &auth.session_id,
                &json!({"runtime_healthy":true,"loaded_models":[invalid]})
            )
            .await
            .is_err()
    );
    let loaded: bool = connection
        .client()
        .query_one(
            "SELECT is_loaded FROM worker_models WHERE worker_id='PC01'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(loaded, "invalid heartbeat must roll back inventory changes");
    cluster
        .heartbeat(
            "PC01",
            &auth.session_id,
            &json!({"vram_free_mb":0,"runtime_healthy":true,"loaded_models":[identity]}),
        )
        .await
        .unwrap();
    cluster
        .submit(
            "second",
            None,
            &json!({"model_id":"exact","model_version":"1","workload":"text","input":{}}),
        )
        .await
        .unwrap();
    assert!(
        cluster.reserve().await.unwrap().is_none(),
        "zero free headroom must reject generation"
    );
    cluster
        .heartbeat(
            "PC01",
            &auth.session_id,
            &json!({"vram_free_mb":4096,"runtime_healthy":false,"loaded_models":[]}),
        )
        .await
        .unwrap();
    let loaded: bool = connection
        .client()
        .query_one(
            "SELECT is_loaded FROM worker_models WHERE worker_id='PC01'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(!loaded);
    assert!(cluster.reserve().await.unwrap().is_none());
    cluster.heartbeat("PC01", &auth.session_id, &json!({"vram_free_mb":4096,"runtime_healthy":true,"loaded_models":[{"model_id":"exact","version":"1","manifest_sha256":"sha256","runtime_version":"r1","verified":true,"is_loaded":true}]})).await.unwrap();
    cluster
        .cancel("owner", job["id"].as_str().unwrap())
        .await
        .unwrap();
    let mut ack = assigned.clone();
    ack["v"] = json!(1);
    ack["type"] = json!("JOB_FAILED");
    ack["session_id"] = json!(auth.session_id);
    ack["ts"] = json!(chrono::Utc::now().to_rfc3339());
    ack["seq"] = json!(1);
    ack["cancelled"] = json!(true);
    cluster
        .apply_frame(
            "PC01",
            &ninerouter::cluster::protocol::Frame::decode(&ack.to_string()).unwrap(),
        )
        .await
        .unwrap();
    let row=connection.client().query_one("SELECT w.runtime_healthy,m.is_loaded FROM workers w JOIN worker_models m ON m.worker_id=w.id WHERE w.id='PC01'", &[]).await.unwrap();
    assert!(
        !row.get::<_, bool>(0) && !row.get::<_, bool>(1),
        "cleanup acknowledgement must revoke loaded admission before a later heartbeat"
    );
    drop(active);
    drop(standby);
    drop(cluster);
    connection
        .client()
        .batch_execute(&format!(
            "DROP SCHEMA \"{}\" CASCADE",
            db.pg_schema().unwrap()
        ))
        .await
        .unwrap();
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

struct Gateway {
    root: std::path::PathBuf,
    db: Arc<Database>,
    url: String,
    client: reqwest::Client,
    server: tokio::task::JoinHandle<()>,
    llama: tokio::task::JoinHandle<()>,
    workers: Vec<tokio::task::JoinHandle<()>>,
    legacy_calls: Arc<std::sync::atomic::AtomicUsize>,
}

async fn spawn_http(router: axum::Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    (
        url,
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() }),
    )
}

fn completed(model: &str, tool: bool) -> Value {
    let message = if tool {
        json!({"role":"assistant","content":null,"tool_calls":[{"id":"call_weather","type":"function","function":{"name":"weather","arguments":"{\"city\":\"Paris\"}"}}]})
    } else {
        json!({"role":"assistant","content":"loopback hello"})
    };
    json!({"id":"chatcmpl-loopback","object":"chat.completion","created":1,"model":model,"choices":[{"index":0,"message":message,"finish_reason":if tool {"tool_calls"} else {"stop"}}],"usage":{"prompt_tokens":7,"completion_tokens":3,"total_tokens":10}})
}

fn parallel_tools() -> Vec<Value> {
    (0..8).rev().map(|index| json!({"index":index,"id":format!("call_tool_{index}"),"type":"function","function":{"name":format!("tool_{index}"),"arguments":format!("{{\"index\":{index}}}")}})).collect()
}

impl Gateway {
    async fn new() -> Option<Self> {
        Self::with_model_tpm(None).await
    }

    async fn with_model_tpm(tpm: Option<u64>) -> Option<Self> {
        let url = std::env::var("TEST_DATABASE_URL").ok()?;
        let root = std::env::temp_dir().join(format!(
            "forest-gateway-http-{}",
            chrono::Utc::now().timestamp_nanos_opt().unwrap()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let mut config = Config {
            data_dir: root.clone(),
            jwt_secret: "task4-local-only".into(),
            ..Default::default()
        };
        if let Some(tpm) = tpm {
            config.rate_limit.model_rate_limit_enabled = true;
            config.rate_limit.model_default_tpm = Some(tpm);
        }
        let config = Arc::new(config);
        let db = Database::open_postgres(&config, &url).unwrap();
        db.save_api_key(&ApiKey {
            id: "gateway".into(),
            key: "sk-gateway".into(),
            owner_ref: Some("alice".into()),
            ..Default::default()
        })
        .unwrap();
        db.save_api_key(&ApiKey {
            id: "other-owner".into(),
            key: "sk-other-owner".into(),
            owner_ref: Some("bob".into()),
            ..Default::default()
        })
        .unwrap();
        let connection = db
            .pg_backend()
            .unwrap()
            .cluster_pool()
            .acquire()
            .await
            .unwrap();
        for (model, workload, runtime) in [
            ("exact", "text", "llama.cpp"),
            ("other", "text", "llama.cpp"),
            ("deprecated", "text", "llama.cpp"),
            ("embed", "embedding", "llama.cpp"),
        ] {
            connection.client().execute("INSERT INTO model_versions(id,model_id,version,workload,runtime,manifest_json,manifest_sha256,signature_b64,min_vram_mb,min_disk_bytes,runtime_version,deprecated) VALUES($1,$1,'1',$2,$3,'{\"execution_vram_mb\":64}','sha256','signature',100,10,'r1',$4)", &[&model,&workload,&runtime,&(model == "deprecated")]).await.unwrap();
        }
        let legacy_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let llama_router = axum::Router::new()
            .route("/v1/embeddings", axum::routing::post(|axum::Json(body):axum::Json<Value>| async move {
                let values = body["input"].as_array();
                let count = values.filter(|values| values.first().is_some_and(|value| !value.is_number())).map(Vec::len).unwrap_or(1);
                axum::Json(json!({"object":"list","model":body["model"],"data":(0..count).map(|index|json!({"object":"embedding","index":index,"embedding":[0.25,-0.5,0.75]})).collect::<Vec<_>>(),"usage":{"prompt_tokens":2,"total_tokens":2}}))
            }))
            .route("/v1/chat/completions", axum::routing::post(|axum::Json(body):axum::Json<Value>| async move {
                assert_eq!(body["stream"], true);
                let tool = body["messages"].to_string().contains("tool");
                let deltas = if body["messages"].to_string().contains("parallel tool") { vec![json!({"tool_calls":parallel_tools()})] } else if tool { vec![json!({"tool_calls":[{"index":0,"id":"call_weather","type":"function","function":{"name":"weather","arguments":"{\"city\":"}}]}), json!({"tool_calls":[{"index":0,"function":{"arguments":"\"Paris\"}"}}]})] } else { vec![json!({"role":"assistant","content":"loopback "}),json!({"content":"hello"})] };
                let mut output = String::new();
                for delta in deltas { output.push_str(&format!("data: {}\n\n",json!({"id":"chatcmpl-loopback","object":"chat.completion.chunk","created":1,"model":body["model"],"choices":[{"index":0,"delta":delta,"finish_reason":null}]}))); }
                output.push_str(&format!("data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",json!({"id":"chatcmpl-loopback","object":"chat.completion.chunk","created":1,"model":body["model"],"choices":[{"index":0,"delta":{},"finish_reason":if tool {"tool_calls"} else {"stop"}}]}),json!({"id":"chatcmpl-loopback","object":"chat.completion.chunk","created":1,"model":body["model"],"choices":[],"usage":{"prompt_tokens":7,"completion_tokens":3,"total_tokens":10}})));
                ([("content-type","text/event-stream")],output)
            }))
            .route("/legacy/v1/embeddings", axum::routing::post({let count=legacy_calls.clone();move |axum::Json(body):axum::Json<Value>| {let count=count.clone();async move {
                count.fetch_add(1,std::sync::atomic::Ordering::SeqCst);
                axum::Json(json!({"object":"list","model":body["model"],"data":[{"object":"embedding","index":0,"embedding":[0.1,0.2]}],"usage":{"prompt_tokens":2,"total_tokens":2}}))
            }}}))
            .route("/legacy/v1/chat/completions", axum::routing::post({let count=legacy_calls.clone();move |axum::Json(body):axum::Json<Value>| {let count=count.clone();async move {
                count.fetch_add(1,std::sync::atomic::Ordering::SeqCst);
                axum::Json(completed(body["model"].as_str().unwrap(),false))
            }}}));
        let (llama_url, llama) = spawn_http(llama_router).await;
        db.save_provider_connection(&ninerouter::db::ProviderConnection {
            id: "local-legacy".into(),
            provider: "openai".into(),
            auth_type: "api-key".into(),
            name: Some("local fixture".into()),
            email: None,
            priority: Some(1),
            is_active: true,
            data: ninerouter::db::ConnectionData {
                base_url: Some(format!("{llama_url}/legacy/v1")),
                api_key: Some("fixture-only".into()),
                ..Default::default()
            },
            raw_data: String::new(),
            created_at: String::new(),
            updated_at: String::new(),
        })
        .unwrap();
        let (url, server) = spawn_http(ninerouter::routes::create_router(state(
            db.clone(),
            config.clone(),
        )))
        .await;
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(12))
            .build()
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if client
                    .get(format!("{url}/ready"))
                    .send()
                    .await
                    .unwrap()
                    .status()
                    == 200
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        db.save_settings(&json!({"password":"gateway-fixture-admin"}))
            .unwrap();
        let login: Value = client
            .post(format!("{url}/api/auth/login"))
            .json(&json!({"password":"gateway-fixture-admin"}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let admin_session = login["token"].as_str().unwrap();
        let mut workers = Vec::new();
        for (worker, models) in [("PC01", vec!["exact"]), ("PC02", vec!["other", "embed"])] {
            let enrollment: Value = client
                .post(format!("{url}/v1/admin/workers/enroll"))
                .bearer_auth(admin_session)
                .json(&json!({"worker_id":worker}))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            let endpoint = format!("{}/ws/v1/workers", url.replacen("http://", "ws://", 1));
            let (mut socket, _) = tokio_tungstenite::connect_async(endpoint).await.unwrap();
            socket.send(tokio_tungstenite::tungstenite::Message::Text(json!({"v":1,"type":"AUTH","session_id":"","ts":chrono::Utc::now().to_rfc3339(),"worker_id":worker,"token":enrollment["enrollment_token"]}).to_string().into())).await.unwrap();
            let auth: Value =
                serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap())
                    .unwrap();
            let session = auth["session_id"].as_str().unwrap().to_owned();
            let identities:Vec<Value> = models.iter().map(|model|json!({"model_id":model,"version":"1","workload":if *model=="embed" {"embedding"} else {"text"},"manifest_sha256":"sha256","runtime_version":"r1","verified":true,"is_loaded":false})).collect();
            socket.send(tokio_tungstenite::tungstenite::Message::Text(json!({"v":1,"type":"REGISTER","session_id":session,"ts":chrono::Utc::now().to_rfc3339(),"models":identities,"vram_total_mb":32768,"vram_free_mb":32768,"disk_free_bytes":10000,"capacity":1,"runtime_healthy":true}).to_string().into())).await.unwrap();
            let reconcile: Value =
                serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap())
                    .unwrap();
            assert_eq!(reconcile["type"], "RECONCILE");
            let llama_url = llama_url.clone();
            workers.push(tokio::spawn(async move {
                let client=reqwest::Client::new();
                let mut timer=tokio::time::interval(std::time::Duration::from_secs(5));
                let mut held:Option<Value>=None;
                let mut retried=false;
                loop {
                    let frame=tokio::select! {
                        _=timer.tick()=>json!({"type":"HEARTBEAT","vram_free_mb":32768,"disk_free_bytes":10000,"runtime_healthy":true,"loaded_models":[]}),
                        message=socket.next()=>{
                            let Some(Ok(message))=message else {break};
                            if message.is_close(){break}
                            let Ok(assignment)=serde_json::from_str::<Value>(message.to_text().unwrap()) else {continue};
                            match assignment["type"].as_str().unwrap_or_default() {
                                "JOB_CANCEL"=>{
                                    if let Some(mut failure)=held.take(){failure["type"]=json!("JOB_FAILED");failure["seq"]=json!(3);failure["cancelled"]=json!(true);failure}else{continue}
                                }
                                "JOB_ASSIGN"=>{
                                    let frame=|kind:&str,seq:i64|{let mut frame=assignment.clone();frame["v"]=json!(1);frame["type"]=json!(kind);frame["session_id"]=json!(session);frame["ts"]=json!(chrono::Utc::now().to_rfc3339());frame["seq"]=json!(seq);frame};
                                    socket.send(tokio_tungstenite::tungstenite::Message::Text(frame("JOB_ACCEPT",1).to_string().into())).await.unwrap();
                                    let input=&assignment["request"]["input"];
                                    if assignment["request"]["workload"] == "embedding" {
                                        let response:Value=client.post(format!("{llama_url}/v1/embeddings")).json(input).send().await.unwrap().json().await.unwrap();
                                        let mut complete=frame("JOB_COMPLETE",2);complete["result"]=response;
                                        socket.send(tokio_tungstenite::tungstenite::Message::Text(complete.to_string().into())).await.unwrap();
                                        continue;
                                    }
                                    let response=client.post(format!("{llama_url}/v1/chat/completions")).json(input).send().await.unwrap();
                                    let bytes=response.bytes().await.unwrap();
                                    let mut decoder=ninerouter::worker::sse::SseDecoder::default();
                                    let chunks=decoder.push(&bytes).unwrap();decoder.finish().unwrap();
                                    let mut token=frame("TOKEN_BATCH",2);token["tokens"]=json!(chunks);
                                    socket.send(tokio_tungstenite::tungstenite::Message::Text(token.to_string().into())).await.unwrap();
                                    if input["messages"].to_string().contains("hold") {held=Some(token);continue}
                                    if input["messages"].to_string().contains("retry") && !retried {retried=true;frame("JOB_FAILED",3)}
                                    else {let mut complete=frame("JOB_COMPLETE",3);complete["result"]=completed(assignment["model_id"].as_str().unwrap(),input["messages"].to_string().contains("tool"));if input["messages"].to_string().contains("parallel tool"){complete["result"]["choices"][0]["message"]["tool_calls"]=json!(parallel_tools().into_iter().map(|mut tool|{tool.as_object_mut().unwrap().remove("index");tool}).collect::<Vec<_>>());}if input["messages"].to_string().contains("tpm"){complete["result"]["usage"]=json!({"prompt_tokens":7,"completion_tokens":993,"total_tokens":1000});}complete}
                                }
                                _=>continue,
                            }
                        }
                    };
                    let mut frame=frame;
                    if frame["type"] == "JOB_COMPLETE" {
                        for (prompt, arguments) in [("malformed tool", "{"), ("array tool", "[]"), ("null tool", "null"), ("scalar tool", "42")] {
                            if frame["request"]["input"]["messages"].to_string().contains(prompt) {
                                frame["result"]["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"] = json!(arguments);
                            }
                        }
                    }
                    frame["v"]=json!(1);frame["session_id"]=json!(session);frame["ts"]=json!(chrono::Utc::now().to_rfc3339());
                    if socket.send(tokio_tungstenite::tungstenite::Message::Text(frame.to_string().into())).await.is_err(){break}
                    if frame["type"]=="JOB_FAILED" {
                        socket.send(tokio_tungstenite::tungstenite::Message::Text(json!({"v":1,"type":"HEARTBEAT","session_id":session,"ts":chrono::Utc::now().to_rfc3339(),"vram_free_mb":32768,"disk_free_bytes":10000,"runtime_healthy":true,"loaded_models":[]}).to_string().into())).await.unwrap();
                    }
                }
            }));
        }
        Some(Self {
            root,
            db,
            url,
            client,
            server,
            llama,
            workers,
            legacy_calls,
        })
    }

    async fn post(&self, path: &str, body: Value) -> reqwest::Response {
        self.client
            .post(format!("{}{path}", self.url))
            .bearer_auth("sk-gateway")
            .json(&body)
            .send()
            .await
            .unwrap()
    }

    async fn close(self) {
        for worker in self.workers {
            worker.abort();
            let _ = worker.await;
        }
        self.server.abort();
        let _ = self.server.await;
        self.llama.abort();
        let _ = self.llama.await;
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let connection = self
            .db
            .pg_backend()
            .unwrap()
            .cluster_pool()
            .acquire()
            .await
            .unwrap();
        connection
            .client()
            .batch_execute(&format!(
                "DROP SCHEMA \"{}\" CASCADE",
                self.db.pg_schema().unwrap()
            ))
            .await
            .unwrap();
        drop(self.db);
        std::fs::remove_dir_all(self.root).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gemini_nonstream_tool_arguments_require_valid_json_objects() {
    let Some(gateway) = Gateway::new().await else {
        return;
    };
    for prompt in [
        "valid tool",
        "malformed tool",
        "array tool",
        "null tool",
        "scalar tool",
    ] {
        let response = gateway
            .post(
                "/v1beta/models/cluster/exact@1:generateContent",
                json!({"contents":[{"parts":[{"text":prompt}]}]}),
            )
            .await;
        let status = response.status();
        let value: Value = response.json().await.unwrap();
        if prompt == "valid tool" {
            assert_eq!(status, 200, "{value}");
            assert_eq!(
                value["candidates"][0]["content"]["parts"][0]["functionCall"],
                json!({"name":"weather","args":{"city":"Paris"}})
            );
        } else {
            assert_eq!(status, 502, "{prompt}: {value}");
            assert_eq!(value["error"]["status"], "UNAVAILABLE");
            assert!(value.get("candidates").is_none());
        }
    }
    assert_eq!(
        gateway
            .legacy_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    gateway.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gemini_exact_path_translates_nonstream_stream_tools_and_fails_without_fallback() {
    let Some(gateway) = Gateway::new().await else {
        return;
    };
    let body = json!({"model":"openai/ignored-body-model","contents":[{"role":"user","parts":[{"text":"hello"}]}],"generationConfig":{"maxOutputTokens":100}});
    let response = gateway
        .client
        .post(format!(
            "{}/v1beta/models/cluster/exact@1:generateContent?key=sk-gateway",
            gateway.url
        ))
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200, "{}", response.text().await.unwrap());
    assert!(response.headers().contains_key("x-forest-job-id"));
    let value: Value = response.json().await.unwrap();
    assert_eq!(value["modelVersion"], "cluster/exact@1");
    assert_eq!(
        value["candidates"][0]["content"]["parts"][0]["text"],
        "loopback hello"
    );
    assert_eq!(value["candidates"][0]["finishReason"], "STOP");
    assert_eq!(value["usageMetadata"]["totalTokenCount"], 10);
    let response = gateway
        .post(
            "/api/v1beta/models/cluster%2Fexact%401:streamGenerateContent?alt=sse",
            json!({"contents":[{"parts":[{"text":"tool"}]}]}),
        )
        .await;
    assert_eq!(response.status(), 200, "{}", response.text().await.unwrap());
    let id = response.headers()["x-forest-job-id"]
        .to_str()
        .unwrap()
        .to_owned();
    let text = response.text().await.unwrap();
    assert!(
        text.contains("\"functionCall\":{\"args\":{\"city\":\"Paris\"},\"name\":\"weather\"}"),
        "{text}"
    );
    assert_eq!(
        text.matches("\"finishReason\":\"STOP\"").count(),
        1,
        "{text}"
    );
    assert!(text.contains("\"totalTokenCount\":10"), "{text}");
    assert!(!text.contains("[DONE]"));
    let other = gateway
        .client
        .post(format!(
            "{}/v1beta/models/cluster/exact@1:streamGenerateContent",
            gateway.url
        ))
        .bearer_auth("sk-other-owner")
        .header("x-forest-job-id", &id)
        .json(&json!({"contents":[{"parts":[{"text":"tool"}]}]}))
        .send()
        .await
        .unwrap();
    assert!(!other.status().is_success());
    for path in [
        "/v1beta/models/cluster/exact@missing:generateContent",
        "/v1beta/models/cluster/deprecated@1:generateContent",
        "/v1beta/models/cluster/exact@1:countTokens",
        "/v1beta/models/cluster%2fexact@1:unknown",
    ] {
        let response = gateway.post(path, body.clone()).await;
        assert!(!response.status().is_success(), "{path}");
    }
    let denied = gateway
        .client
        .post(format!(
            "{}/v1beta/models/cluster/exact@1:generateContent",
            gateway.url
        ))
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), 401);
    let denied: Value = denied.json().await.unwrap();
    assert_eq!(denied["error"]["code"], 401);
    assert_eq!(denied["error"]["status"], "UNAUTHENTICATED");
    let cross_origin = gateway
        .client
        .post(format!(
            "{}/v1beta/models/cluster/exact@1:generateContent",
            gateway.url
        ))
        .bearer_auth("sk-gateway")
        .header("origin", "https://attacker.invalid")
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(cross_origin.status(), 403);
    let mut key = gateway.db.get_api_key_by_id("gateway").unwrap().unwrap();
    key.allowed_endpoints = "/v1/chat/completions".into();
    gateway.db.save_api_key(&key).unwrap();
    assert_eq!(
        gateway
            .post(
                "/v1beta/models/cluster/exact@1:generateContent",
                body.clone()
            )
            .await
            .status(),
        403
    );
    key.allowed_endpoints = "/v1beta/models/*".into();
    gateway.db.save_api_key(&key).unwrap();
    assert_eq!(
        gateway
            .post(
                "/v1beta/models/cluster/exact@1:generateContent",
                body.clone()
            )
            .await
            .status(),
        200
    );
    assert_eq!(
        gateway
            .legacy_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    key.allowed_endpoints.clear();
    gateway.db.save_api_key(&key).unwrap();
    let legacy = gateway
        .post("/v1beta/models/openai/legacy-fixture:generateContent", body)
        .await;
    assert_eq!(legacy.status(), 200, "{}", legacy.text().await.unwrap());
    assert_eq!(
        gateway
            .legacy_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    gateway.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gemini_stream_cancel_emits_error_without_success_or_provider_fallback() {
    let Some(gateway) = Gateway::new().await else {
        return;
    };
    let response = gateway
        .post(
            "/v1beta/models/cluster/exact@1:streamGenerateContent",
            json!({"contents":[{"parts":[{"text":"hold"}]}]}),
        )
        .await;
    assert_eq!(response.status(), 200);
    let id = response.headers()["x-forest-job-id"]
        .to_str()
        .unwrap()
        .to_owned();
    let mut stream = response.bytes_stream();
    let mut text = String::new();
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while !text.contains("loopback ") {
            text.push_str(std::str::from_utf8(&stream.next().await.unwrap().unwrap()).unwrap());
        }
    })
    .await
    .unwrap();
    let foreign = gateway
        .client
        .post(format!("{}/v1/jobs/{id}/cancel", gateway.url))
        .bearer_auth("sk-other-owner")
        .send()
        .await
        .unwrap();
    assert_eq!(foreign.status(), 404);
    let cancelled = gateway
        .client
        .post(format!("{}/v1/jobs/{id}/cancel", gateway.url))
        .bearer_auth("sk-gateway")
        .send()
        .await
        .unwrap();
    assert!(cancelled.status().is_success());
    while let Some(chunk) = stream.next().await {
        text.push_str(std::str::from_utf8(&chunk.unwrap()).unwrap());
    }
    assert!(
        text.contains("event: error") && text.contains("job_cancelled"),
        "{text}"
    );
    assert!(
        !text.contains("finishReason") && !text.contains("[DONE]"),
        "{text}"
    );
    assert_eq!(
        gateway
            .legacy_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    gateway.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn embedding_gateway_exact_workload_caps_owner_and_no_fallback() {
    let Some(gateway) = Gateway::new().await else {
        return;
    };
    let body = json!({"model":"cluster/embed@1","input":["tree","forest"],"encoding_format":"float","dimensions":3});
    let denied = gateway
        .client
        .post(format!("{}/v1/embeddings", gateway.url))
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), 401);
    let response = gateway.post("/v1/embeddings", body.clone()).await;
    assert_eq!(response.status(), 200, "{}", response.text().await.unwrap());
    let id = response.headers()["x-forest-job-id"]
        .to_str()
        .unwrap()
        .to_owned();
    let result: Value = response.json().await.unwrap();
    assert_eq!(result["model"], "cluster/embed@1");
    assert_eq!(result["data"].as_array().unwrap().len(), 2);
    assert_eq!(
        result["data"][1],
        json!({"object":"embedding","index":1,"embedding":[0.25,-0.5,0.75]})
    );
    let wrong_owner = gateway
        .client
        .post(format!("{}/v1/embeddings", gateway.url))
        .bearer_auth("sk-other-owner")
        .header("x-forest-job-id", &id)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert!(!wrong_owner.status().is_success());
    let resume = gateway
        .client
        .post(format!("{}/v1/embeddings", gateway.url))
        .bearer_auth("sk-gateway")
        .header("x-forest-job-id", &id)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(resume.status(), 200);
    assert_eq!(resume.json::<Value>().await.unwrap(), result);
    for (field, value) in [
        ("dimensions", json!(4097)),
        ("dimensions", json!(-1)),
        ("encoding_format", json!("base64")),
        ("stream", json!(true)),
        ("input", json!(vec!["x"; 33])),
        ("input", json!("x".repeat(32769))),
        ("input", json!([1, -1])),
        ("input", json!(["x", [1]])),
    ] {
        let mut invalid = body.clone();
        invalid[field] = value;
        assert_eq!(
            gateway.post("/v1/embeddings", invalid).await.status(),
            400,
            "{field}"
        );
    }
    for model in ["cluster/embed@missing", "cluster/exact@1"] {
        assert!(
            !gateway
                .post("/api/v1/embeddings", json!({"model":model,"input":"hi"}))
                .await
                .status()
                .is_success(),
            "{model}"
        );
    }
    let connection = gateway
        .db
        .pg_backend()
        .unwrap()
        .cluster_pool()
        .acquire()
        .await
        .unwrap();
    connection
        .client()
        .execute(
            "UPDATE model_versions SET runtime='comfyui' WHERE model_id='embed'",
            &[],
        )
        .await
        .unwrap();
    assert!(
        !gateway
            .post("/embeddings", body)
            .await
            .status()
            .is_success()
    );
    drop(connection);
    assert_eq!(
        gateway
            .legacy_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    let legacy = gateway
        .post(
            "/v1/embeddings",
            json!({"model":"openai/legacy-embedding","input":"forest"}),
        )
        .await;
    assert_eq!(legacy.status(), 200, "{}", legacy.text().await.unwrap());
    assert_eq!(
        legacy.json::<Value>().await.unwrap()["data"][0]["embedding"],
        json!([0.1, 0.2])
    );
    assert_eq!(
        gateway
            .legacy_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    gateway.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_router_bridges_all_protocols_exact_models_and_legacy_provider() {
    let Some(gateway) = Gateway::new().await else {
        return;
    };
    for (endpoint, body) in [
        (
            "/v1/chat/completions",
            json!({"model":"cluster/exact@1","messages":[{"role":"user","content":"hello"}]}),
        ),
        (
            "/v1/messages",
            json!({"model":"cluster/exact@1","max_tokens":100,"messages":[{"role":"user","content":"tool"}]}),
        ),
        (
            "/v1/responses",
            json!({"model":"cluster/exact@1","input":"tool"}),
        ),
    ] {
        let response = gateway.post(endpoint, body.clone()).await;
        assert_eq!(
            response.status(),
            200,
            "{endpoint}: {}",
            response.text().await.unwrap()
        );
        let value: Value = response.json().await.unwrap();
        assert_eq!(value["model"], "cluster/exact@1");
        if endpoint.ends_with("completions") {
            assert_eq!(value["choices"][0]["message"]["content"], "loopback hello");
            assert_eq!(value["usage"]["total_tokens"], 10);
        }
        if endpoint.ends_with("messages") {
            assert_eq!(value["content"][0]["type"], "tool_use");
            assert_eq!(value["content"][0]["input"]["city"], "Paris");
            assert_eq!(value["stop_reason"], "tool_use");
            assert_eq!(value["usage"]["output_tokens"], 3);
        }
        if endpoint.ends_with("responses") {
            assert_eq!(value["output"][0]["type"], "function_call");
            assert_eq!(value["usage"]["output_tokens"], 3);
        }
        let mut streaming = body;
        streaming["stream"] = json!(true);
        let response = gateway.post(endpoint, streaming).await;
        assert_eq!(response.status(), 200);
        assert!(response.headers().contains_key("x-forest-job-id"));
        let text = response.text().await.unwrap();
        assert!(text.contains("id: "), "{text}");
        if endpoint.ends_with("completions") {
            assert!(text.contains("[DONE]"));
            assert!(text.contains("loopback "));
        }
        if endpoint.ends_with("messages") {
            assert!(text.contains("input_json_delta"), "{text}");
            assert!(text.contains("tool_use"));
            assert!(text.contains("\"output_tokens\":3"), "{text}");
            assert_eq!(text.matches("event: message_stop").count(), 1);
        }
        if endpoint.ends_with("responses") {
            assert!(
                text.contains("response.function_call_arguments.delta"),
                "{text}"
            );
            assert_eq!(text.matches("event: response.completed").count(), 1);
            assert!(text.contains("\"output_tokens\":3"));
        }
    }
    let left = gateway.post(
        "/v1/chat/completions",
        json!({"model":"cluster/exact@1","messages":[{"role":"user","content":"hello"}]}),
    );
    let right = gateway.post(
        "/v1/chat/completions",
        json!({"model":"cluster/other@1","messages":[{"role":"user","content":"hello"}]}),
    );
    let (left, right) = tokio::join!(left, right);
    assert_eq!(left.status(), 200);
    assert_eq!(right.status(), 200);
    for model in [
        "exact",
        "exact@missing",
        "cluster/exact@missing",
        "cluster/deprecated@1",
        "cluster/missing@1",
    ] {
        eprintln!("gateway unavailable identity: {model}");
        let response = gateway
            .post(
                "/v1/chat/completions",
                json!({"model":model,"messages":[{"role":"user","content":"hi"}]}),
            )
            .await;
        assert!(!response.status().is_success(), "{model}");
    }
    assert_eq!(
        gateway
            .legacy_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    eprintln!("gateway legacy provider");
    let legacy=gateway.post("/v1/chat/completions",json!({"model":"openai/legacy-fixture","messages":[{"role":"user","content":"hello legacy"}]})).await;
    assert_eq!(legacy.status(), 200, "{}", legacy.text().await.unwrap());
    assert_eq!(
        gateway
            .legacy_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    let standby =
        ninerouter::routes::create_router(state(gateway.db.clone(), Arc::new(Config::default())));
    let legacy=standby.clone().oneshot(request("/v1/chat/completions",json!({"model":"openai/legacy-fixture","messages":[{"role":"user","content":"hello standby"}]}),Some("sk-gateway"))).await.unwrap();
    assert_eq!(
        legacy.status(),
        200,
        "legacy routing on a standby replica must not require cluster Master ownership"
    );
    assert_eq!(
        gateway
            .legacy_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        2
    );
    let models: Value = gateway
        .client
        .get(format!("{}/v1/models", gateway.url))
        .bearer_auth("sk-gateway")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        models["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|model| model["id"] == "cluster/exact@1" && model["available"] == true)
    );
    assert!(
        !models["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|model| model["id"] == "cluster/deprecated@1")
    );
    let response = standby
        .oneshot(
            Request::get("/v1/models")
                .header("authorization", "Bearer sk-gateway")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let standby_models: Value = serde_json::from_slice(
        &axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    let cluster_models = |models: &Value| {
        models["data"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|model| model["owned_by"] == "cluster")
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(
        cluster_models(&models),
        cluster_models(&standby_models),
        "a non-owning router must report the same healthy cluster availability as the active replica"
    );

    gateway.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn responses_parallel_tool_completion_resume_has_no_duplicates_or_loss() {
    fn semantic(event: ninerouter::sse::ServerSentEvent) -> Value {
        let mut data: Value = serde_json::from_str(&event.data).unwrap();
        if let Some(response) = data.get_mut("response").and_then(Value::as_object_mut) {
            response.remove("created_at");
        }
        json!({"id":event.id,"event":event.event,"data":data})
    }
    let Some(gateway) = Gateway::new().await else {
        return;
    };
    let body = json!({"model":"cluster/exact@1","stream":true,"input":"parallel tool"});
    let response = gateway.post("/v1/responses", body.clone()).await;
    assert_eq!(response.status(), 200);
    let job = response.headers()["x-forest-job-id"]
        .to_str()
        .unwrap()
        .to_owned();
    let mut stream = response.bytes_stream();
    let mut parser = ninerouter::sse::SseParser::new();
    let mut prefix = Vec::new();
    let mut tools_closed = 0;
    'receive: loop {
        let bytes = tokio::time::timeout(std::time::Duration::from_secs(5), stream.next())
            .await
            .unwrap()
            .expect("stream must reach partial completion")
            .unwrap();
        for event in parser.push(std::str::from_utf8(&bytes).unwrap()) {
            if event.event.as_deref() == Some("response.output_item.done") {
                tools_closed += 1;
            }
            prefix.push(semantic(event));
            if tools_closed == 2 {
                break 'receive;
            }
        }
    }
    drop(stream);
    let cursor = prefix.last().unwrap()["id"].as_str().unwrap().to_owned();
    let connection = gateway
        .db
        .pg_backend()
        .unwrap()
        .cluster_pool()
        .acquire()
        .await
        .unwrap();
    let complete: i64 = connection
        .client()
        .query_one(
            "SELECT id FROM job_events WHERE job_id=$1 AND event_type='complete'",
            &[&job],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        cursor,
        format!("{complete}:3"),
        "disconnect must land inside translated durable completion subevents"
    );
    let resumed = gateway
        .client
        .post(format!("{}/v1/responses", gateway.url))
        .bearer_auth("sk-gateway")
        .header("x-forest-job-id", &job)
        .header("last-event-id", &cursor)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(resumed.status(), 200);
    let resumed = resumed.text().await.unwrap();
    prefix.extend(
        ninerouter::sse::SseParser::new()
            .push(&resumed)
            .into_iter()
            .map(semantic),
    );
    let full = gateway
        .client
        .post(format!("{}/v1/responses", gateway.url))
        .bearer_auth("sk-gateway")
        .header("x-forest-job-id", &job)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(full.status(), 200);
    let full = full.text().await.unwrap();
    let full: Vec<Value> = ninerouter::sse::SseParser::new()
        .push(&full)
        .into_iter()
        .map(semantic)
        .collect();
    assert_eq!(
        prefix, full,
        "partial delivery plus reconstructed replay must equal an uninterrupted semantic event stream"
    );
    for index in 0..8 {
        let arguments: Vec<&Value> = prefix
            .iter()
            .filter(|event| {
                event["event"] == "response.function_call_arguments.done"
                    && event["data"]["item_id"] == format!("fc_call_tool_{index}")
            })
            .collect();
        assert_eq!(
            arguments.len(),
            1,
            "tool {index} arguments must neither repeat nor disappear"
        );
        assert_eq!(
            arguments[0]["data"]["arguments"],
            format!("{{\"index\":{index}}}")
        );
        let items: Vec<&Value> = prefix
            .iter()
            .filter(|event| {
                event["event"] == "response.output_item.done"
                    && event["data"]["item"]["call_id"] == format!("call_tool_{index}")
            })
            .collect();
        assert_eq!(
            items.len(),
            1,
            "tool {index} output must neither repeat nor disappear"
        );
    }
    let completed: Vec<&Value> = prefix
        .iter()
        .filter(|event| event["event"] == "response.completed")
        .collect();
    assert_eq!(completed.len(), 1);
    assert_eq!(
        completed[0]["data"]["response"]["output"]
            .as_array()
            .unwrap()
            .len(),
        8
    );
    assert_eq!(
        completed[0]["data"]["response"]["usage"]["total_tokens"],
        10
    );
    drop(connection);
    gateway.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_stream_resume_cancel_reset_and_key_guards_never_leak_or_complete_errors() {
    let Some(gateway) = Gateway::new().await else {
        return;
    };
    let body = json!({"model":"cluster/exact@1","stream":true,"messages":[{"role":"user","content":"tool"}]});
    let response = gateway.post("/v1/chat/completions", body.clone()).await;
    assert_eq!(response.status(), 200);
    let id = response.headers()["x-forest-job-id"]
        .to_str()
        .unwrap()
        .to_owned();
    let full = response.text().await.unwrap();
    let first_id = full
        .lines()
        .find_map(|line| line.strip_prefix("id: "))
        .unwrap();
    let resume = gateway
        .client
        .post(format!("{}/v1/chat/completions", gateway.url))
        .bearer_auth("sk-gateway")
        .header("x-forest-job-id", &id)
        .header("last-event-id", first_id)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(resume.status(), 200);
    let resumed = resume.text().await.unwrap();
    assert!(
        !resumed.contains("\"name\":\"weather\""),
        "already sent first tool fragment must not replay: {resumed}"
    );
    assert!(resumed.contains("Paris"));
    assert!(resumed.contains("[DONE]"));
    let foreign = gateway
        .client
        .post(format!("{}/v1/chat/completions", gateway.url))
        .bearer_auth("sk-other-owner")
        .header("x-forest-job-id", &id)
        .header("last-event-id", first_id)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(foreign.status(), 404);
    let invalid = gateway
        .client
        .post(format!("{}/v1/chat/completions", gateway.url))
        .bearer_auth("sk-gateway")
        .header("x-forest-job-id", &id)
        .header("last-event-id", "99999999:0")
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(invalid.status(), 400);
    let nonexistent_index = format!("{}:65535", first_id.split(':').next().unwrap());
    let invalid = gateway
        .client
        .post(format!("{}/v1/chat/completions", gateway.url))
        .bearer_auth("sk-gateway")
        .header("x-forest-job-id", &id)
        .header("last-event-id", nonexistent_index)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(
        invalid.status(),
        400,
        "cursor must identify an emitted subevent, not just a durable row"
    );
    let retry = gateway
        .post(
            "/v1/responses",
            json!({"model":"cluster/exact@1","stream":true,"input":"retry"}),
        )
        .await;
    let retry_id = retry.headers()["x-forest-job-id"]
        .to_str()
        .unwrap()
        .to_owned();
    let retry = retry.text().await.unwrap();
    assert!(retry.contains("event: reset"), "{retry}");
    assert!(retry.contains("response.failed"), "{retry}");
    assert!(!retry.contains("response.completed"), "{retry}");
    let last = retry
        .lines()
        .filter_map(|line| line.strip_prefix("id: "))
        .last()
        .unwrap();
    let halfway = format!("{}:0", last.split(':').next().unwrap());
    let partial = gateway
        .client
        .post(format!("{}/v1/responses", gateway.url))
        .bearer_auth("sk-gateway")
        .header("x-forest-job-id", &retry_id)
        .header("last-event-id", halfway)
        .json(&json!({"model":"cluster/exact@1","stream":true,"input":"retry"}))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(partial.contains("event: reset"), "{partial}");
    assert!(
        !partial.contains("response.completed"),
        "a visible partial reset must close the old response: {partial}"
    );
    let resumed = gateway
        .client
        .post(format!("{}/v1/responses", gateway.url))
        .bearer_auth("sk-gateway")
        .header("x-forest-job-id", &retry_id)
        .header("last-event-id", last)
        .json(&json!({"model":"cluster/exact@1","stream":true,"input":"retry"}))
        .send()
        .await
        .unwrap();
    let resumed = resumed.text().await.unwrap();
    assert!(resumed.contains("response.completed"), "{resumed}");
    assert!(!resumed.contains("response.failed"), "{resumed}");
    for endpoint in ["/v1/chat/completions", "/v1/messages", "/v1/responses"] {
        let value = if endpoint.ends_with("responses") {
            json!({"model":"cluster/exact@1","stream":true,"input":"hold"})
        } else {
            json!({"model":"cluster/exact@1","max_tokens":100,"stream":true,"messages":[{"role":"user","content":"hold"}]})
        };
        let response = gateway.post(endpoint, value).await;
        let id = response.headers()["x-forest-job-id"]
            .to_str()
            .unwrap()
            .to_owned();
        let connection = gateway
            .db
            .pg_backend()
            .unwrap()
            .cluster_pool()
            .acquire()
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let count: i64 = connection
                    .client()
                    .query_one(
                        "SELECT count(*) FROM job_events WHERE job_id=$1 AND event_type='token'",
                        &[&id],
                    )
                    .await
                    .unwrap()
                    .get(0);
                if count > 0 {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await
            }
        })
        .await
        .unwrap();
        let cancelled = gateway
            .post(&format!("/v1/jobs/{id}/cancel"), json!({}))
            .await;
        assert_eq!(cancelled.status(), 200);
        let text = response.text().await.unwrap();
        assert!(text.contains("job_cancelled"), "{endpoint} {text}");
        assert!(!text.contains("[DONE]"));
        assert!(!text.contains("response.completed"));
        assert!(!text.contains("event: message_stop"));
        tokio::time::timeout(std::time::Duration::from_secs(5),async{loop{let active:i64=connection.client().query_one("SELECT count(*) FROM resource_leases l JOIN job_attempts a USING(attempt_id) WHERE a.job_id=$1 AND l.released_at IS NULL", &[&id]).await.unwrap().get(0);if active==0{break}tokio::time::sleep(std::time::Duration::from_millis(20)).await}}).await.unwrap();
    }
    for (name, field, value) in [
        ("model", "allowed_models", "cluster/other@1"),
        ("blockedmodel", "blocked_models", "cluster/exact@1"),
        ("endpoint", "allowed_endpoints", "messages"),
        ("blockedendpoint", "blocked_endpoints", "chat/completions"),
        ("provider", "allowed_providers", "openai"),
        ("blockedprovider", "blocked_providers", "cluster"),
        ("forceprovider", "force_provider", "openai"),
        ("forcemodel", "force_model", "cluster/other@1"),
    ] {
        let mut key = serde_json::to_value(ApiKey {
            id: name.into(),
            key: format!("sk-{name}"),
            ..Default::default()
        })
        .unwrap();
        key[field] = json!(value);
        gateway
            .db
            .save_api_key(&serde_json::from_value(key).unwrap())
            .unwrap();
        let response = gateway
            .client
            .post(format!("{}/v1/chat/completions", gateway.url))
            .bearer_auth(format!("sk-{name}"))
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 403, "{name}");
    }
    let response = gateway
        .client
        .post(format!("{}/v1/chat/completions", gateway.url))
        .bearer_auth("sk-gateway")
        .header("origin", "https://evil.invalid")
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 403);
    assert_eq!(
        gateway
            .legacy_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    gateway.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn key_and_owner_concurrency_are_atomic_across_native_and_compatibility_submission() {
    let Some(gateway) = Gateway::new().await else {
        return;
    };
    let key = ApiKey {
        id: "one-slot".into(),
        key: "sk-one-slot".into(),
        owner_ref: Some("alice".into()),
        max_concurrent_requests: 1,
        ..Default::default()
    };
    gateway.db.save_api_key(&key).unwrap();
    let body = json!({"model":"cluster/exact@1","stream":true,"messages":[{"role":"user","content":"hold"}]});
    let post = || {
        gateway
            .client
            .post(format!("{}/v1/chat/completions", gateway.url))
            .bearer_auth("sk-one-slot")
            .json(&body)
            .send()
    };
    let (left, right) = tokio::join!(post(), post());
    let left = left.unwrap();
    let right = right.unwrap();
    assert!(
        [left.status().as_u16(), right.status().as_u16()] == [200, 429]
            || [left.status().as_u16(), right.status().as_u16()] == [429, 200]
    );
    let live = if left.status() == 200 { left } else { right };
    let id = live.headers()["x-forest-job-id"]
        .to_str()
        .unwrap()
        .to_owned();
    let connection = gateway
        .db
        .pg_backend()
        .unwrap()
        .cluster_pool()
        .acquire()
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let running: bool = connection
                .client()
                .query_one("SELECT status='RUNNING' FROM jobs WHERE id=$1", &[&id])
                .await
                .unwrap()
                .get(0);
            if running {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await
        }
    })
    .await
    .unwrap();
    let models: Value = gateway
        .client
        .get(format!("{}/v1/models", gateway.url))
        .bearer_auth("sk-gateway")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        models["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|model| model["id"] == "cluster/exact@1" && model["available"] == false),
        "catalogue must reflect reserved slots"
    );
    let native=gateway.client.post(format!("{}/v1/jobs",gateway.url)).bearer_auth("sk-one-slot").json(&json!({"model_id":"exact","model_version":"1","workload":"text","input":{"messages":[{"role":"user","content":"hi"}]}})).send().await.unwrap();
    assert_eq!(
        native.status(),
        429,
        "native submission must not bypass the same key concurrency guard"
    );
    gateway
        .post(&format!("/v1/jobs/{id}/cancel"), json!({}))
        .await
        .error_for_status()
        .unwrap();
    let text = live.text().await.unwrap();
    assert!(text.contains("job_cancelled"));
    gateway.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_guards_cover_positive_policy_rate_owner_caps_and_catalogue_failure() {
    let Some(gateway) = Gateway::new().await else {
        return;
    };
    let body = json!({"model":"cluster/exact@1","messages":[{"role":"user","content":"hello"}]});
    let key = ApiKey {
        id: "restricted".into(),
        key: "sk-restricted".into(),
        owner_ref: Some("restricted".into()),
        allowed_models: "cluster/exact@1".into(),
        allowed_providers: "cluster".into(),
        force_provider: "cluster".into(),
        force_model: "cluster/exact@1".into(),
        allowed_endpoints: "chat/completions,/v1/jobs".into(),
        rate_limit_requests: 2,
        rate_limit_window_seconds: 60,
        ..Default::default()
    };
    gateway.db.save_api_key(&key).unwrap();
    for _ in 0..2 {
        let response = gateway
            .client
            .post(format!("{}/v1/chat/completions", gateway.url))
            .bearer_auth("sk-restricted")
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200, "{}", response.text().await.unwrap());
    }
    let rate = gateway
        .client
        .post(format!("{}/v1/jobs", gateway.url))
        .bearer_auth("sk-restricted")
        .json(&json!({"model_id":"exact","model_version":"1","workload":"text","input":{}}))
        .send()
        .await
        .unwrap();
    assert_eq!(rate.status(), 429);
    let connection = gateway
        .db
        .pg_backend()
        .unwrap()
        .cluster_pool()
        .acquire()
        .await
        .unwrap();
    connection.client().execute("INSERT INTO users(id,status) VALUES('owner:alice','disabled') ON CONFLICT(id) DO UPDATE SET status='disabled'", &[]).await.unwrap();
    assert_eq!(
        gateway
            .post("/v1/chat/completions", body.clone())
            .await
            .status(),
        403
    );
    for policy in [json!({"daily_jobs":0}), json!({"max_concurrent":0})] {
        connection.client().execute("UPDATE users SET status='active',quota_policy_json=$1::text::jsonb WHERE id='owner:alice'", &[&policy.to_string()]).await.unwrap();
        assert_eq!(
            gateway
                .post("/v1/chat/completions", body.clone())
                .await
                .status(),
            429
        );
        assert_eq!(
            gateway
                .post(
                    "/v1/jobs",
                    json!({"model_id":"exact","model_version":"1","workload":"text","input":{}})
                )
                .await
                .status(),
            429
        );
    }
    connection.client().batch_execute("UPDATE users SET quota_policy_json='{}' WHERE id='owner:alice'; UPDATE model_versions SET manifest_json='{\"execution_vram_mb\":-1}' WHERE model_id='exact'").await.unwrap();
    assert_eq!(
        gateway.post("/v1/chat/completions", body).await.status(),
        400,
        "invalid approved execution profile must fail before creating a queued job"
    );
    connection
        .client()
        .batch_execute("ALTER TABLE model_versions RENAME TO unavailable_catalogue")
        .await
        .unwrap();
    let unavailable_cluster = gateway
        .post(
            "/v1/chat/completions",
            json!({"model":"cluster/exact@1","messages":[{"role":"user","content":"hello"}]}),
        )
        .await;
    assert_eq!(
        unavailable_cluster.status(),
        503,
        "a failed cluster catalogue lookup must not fall back to a provider"
    );
    assert_eq!(
        gateway
            .legacy_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    let legacy = gateway
        .post(
            "/v1/chat/completions",
            json!({"model":"openai/legacy-fixture","messages":[{"role":"user","content":"hello"}]}),
        )
        .await;
    assert_eq!(
        legacy.status(),
        200,
        "legacy provider routing remains available while the cluster catalogue is unavailable"
    );
    assert_eq!(
        gateway
            .legacy_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    gateway.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_completion_usage_enforces_model_tpm_across_gateway_and_native_submission() {
    let Some(gateway) = Gateway::with_model_tpm(Some(1000)).await else {
        return;
    };
    let first = gateway
        .post(
            "/v1/chat/completions",
            json!({"model":"cluster/exact@1","messages":[{"role":"user","content":"tpm"}]}),
        )
        .await;
    assert_eq!(first.status(), 200, "{}", first.text().await.unwrap());
    let first: Value = first.json().await.unwrap();
    assert_eq!(first["usage"]["total_tokens"], 1000);
    assert_eq!(
        gateway
            .post(
                "/v1/jobs",
                json!({"model_id":"exact","model_version":"1","workload":"text","input":{}})
            )
            .await
            .status(),
        429
    );
    assert_eq!(
        gateway
            .post(
                "/v1/chat/completions",
                json!({"model":"cluster/exact@1","messages":[{"role":"user","content":"hello"}]})
            )
            .await
            .status(),
        429
    );
    gateway.close().await;
}
