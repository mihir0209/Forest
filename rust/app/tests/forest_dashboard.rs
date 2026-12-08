use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use ninerouter::{
    cluster::{
        Cluster,
        protocol::{self, Frame},
    },
    config::Config,
    db::Database,
    routes::AppState,
};
use serde_json::{Value, json};
use std::sync::Arc;
use tower::ServiceExt;

struct Fixture {
    router: axum::Router,
    cluster: Arc<Cluster>,
    db: Arc<Database>,
    previous_token: Option<std::ffi::OsString>,
    _env_guard: tokio::sync::OwnedMutexGuard<()>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        unsafe {
            match &self.previous_token {
                Some(token) => std::env::set_var("ADMIN_API_TOKEN", token),
                None => std::env::remove_var("ADMIN_API_TOKEN"),
            }
        }
    }
}

impl Fixture {
    async fn new() -> Option<Self> {
        let url = std::env::var("TEST_DATABASE_URL").ok()?;
        static ENV_LOCK: std::sync::OnceLock<Arc<tokio::sync::Mutex<()>>> =
            std::sync::OnceLock::new();
        let env_guard = ENV_LOCK
            .get_or_init(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
            .lock_owned()
            .await;
        let root =
            std::env::temp_dir().join(format!("forest-dashboard-{}", protocol::identifier()));
        std::fs::create_dir_all(&root).unwrap();
        let config = Arc::new(Config {
            data_dir: root,
            jwt_secret: "dashboard-local-fixture-signing".into(),
            ..Default::default()
        });
        let db = Database::open_postgres(&config, &url).unwrap();
        let cluster = Cluster::new(Some(db.pg_backend().unwrap().cluster_pool()));
        cluster.recover().await.unwrap();
        let tracker = ninerouter::combo_router::ComboTracker::new();
        let state = AppState {
            db: db.clone(),
            config: config.clone(),
            proxy: Arc::new(ninerouter::proxy::ProxyService::new()),
            original: ninerouter::original::Original::empty(),
            combo_tracker: tracker.clone(),
            token_cache: Default::default(),
            circuit_breaker: tracker.circuit_breakers.clone(),
            console_buffer: Default::default(),
            rate_limiter: Arc::new(ninerouter::ratelimit::RateLimiter::from_config(&config)),
        };
        let previous_token = std::env::var_os("ADMIN_API_TOKEN");
        unsafe {
            std::env::set_var("ADMIN_API_TOKEN", "dashboard-local-fixture-token");
        }
        let fixture = Self {
            router: ninerouter::cluster::api::router(state, cluster.clone()),
            cluster,
            db,
            previous_token,
            _env_guard: env_guard,
        };
        fixture.get("/v1/admin/workers").await;
        let pool = fixture.db.pg_backend().unwrap().cluster_pool();
        let connection = pool.acquire().await.unwrap();
        connection.client().batch_execute("INSERT INTO model_versions(id,model_id,version,workload,runtime,manifest_json,manifest_sha256,signature_b64,min_vram_mb,min_disk_bytes,runtime_version) VALUES('dashboard-model','exact','1','text','llama.cpp','{}','fixture-hash','fixture-signature',100,10,'r1')").await.unwrap();
        Some(fixture)
    }

    async fn get(&self, path: &str) -> Value {
        let response = self
            .router
            .clone()
            .oneshot(
                Request::get(path)
                    .header("authorization", "Bearer dashboard-local-fixture-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{path}");
        serde_json::from_slice(&to_bytes(response.into_body(), 1_048_576).await.unwrap()).unwrap()
    }

    async fn register(&self) -> String {
        let token = self.cluster.enroll("PC01", "admin:token").await.unwrap();
        let session = self
            .cluster
            .connect_worker("PC01", &token)
            .await
            .unwrap()
            .session_id;
        self.cluster
            .register("PC01", &session, &Self::registration())
            .await
            .unwrap();
        session
    }

    fn registration() -> Value {
        json!({
            "hostname":"forest-fixture", "os_info":"windows", "models":[{"model_id":"exact","version":"1","manifest_sha256":"fixture-hash","runtime_version":"r1","verified":true}],
            "vram_total_mb":32768,"vram_free_mb":32000,"disk_free_bytes":100000,"capacity":1,"runtime_healthy":true,
            "telemetry":{"gpus":[{"name":"fixture GPU","driver_version":"fixture-driver","memory_total_mb":32768,"memory_used_mb":768,"memory_free_mb":32000,"temperature_c":45,"utilization_percent":12}],"ram_total_bytes":64000,"ram_available_bytes":32000,"disk_free_bytes":100000}
        })
    }

    async fn job(&self) -> Value {
        self.cluster.submit("admin:token", None, &json!({"workload":"text","model_id":"exact","model_version":"1","input":{"messages":[{"role":"user","content":"hello"}]},"deadline_seconds":300})).await.unwrap()
    }

    async fn frame(
        &self,
        assignment: &Value,
        kind: &str,
        seq: u64,
        data: Value,
    ) -> anyhow::Result<bool> {
        let mut value = json!({"v":1,"type":kind,"session_id":assignment["session_id"],"ts":chrono::Utc::now().to_rfc3339(),"job_id":assignment["job_id"],"attempt_id":assignment["attempt_id"],"lease_id":assignment["lease_id"],"seq":seq});
        value
            .as_object_mut()
            .unwrap()
            .extend(data.as_object().unwrap().clone());
        self.cluster
            .apply_frame("PC01", &Frame::decode(&value.to_string()).unwrap())
            .await
    }
}

#[tokio::test]
async fn heartbeat_to_worker_rest_preserves_validated_telemetry_inventory_and_current_leases() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    let session = fixture.register().await;
    let registered = fixture.get("/v1/admin/workers/PC01").await;
    assert_eq!(registered["hostname"], "forest-fixture");
    assert_eq!(
        registered["capabilities_json"]["telemetry"]["gpus"][0]["temperature_c"],
        45
    );
    assert!(registered["capabilities_json"]["telemetry_observed_at"].is_string());
    let job = fixture.job().await;
    let assignment = fixture.cluster.reserve().await.unwrap().unwrap();
    fixture
        .frame(&assignment, "JOB_ACCEPT", 1, json!({}))
        .await
        .unwrap();
    fixture.cluster.heartbeat("PC01", &session, &json!({"runtime_healthy":true,"hostname":"updated-host","os_info":"windows-x64","telemetry":{"gpus":[{"name":"fixture GPU","driver_version":"new-driver","temperature_c":61,"utilization_percent":84}],"ram_total_bytes":64000,"ram_available_bytes":17000,"disk_free_bytes":88000}})).await.unwrap();
    let worker = fixture.get("/v1/admin/workers/PC01").await;
    assert_eq!(worker["hostname"], "updated-host");
    assert_eq!(worker["os_info"], "windows-x64");
    assert_eq!(worker["gpu_model"], "fixture GPU");
    assert_eq!(
        worker["capabilities_json"]["telemetry"]["gpus"][0]["temperature_c"],
        61
    );
    assert_eq!(
        worker["capabilities_json"]["telemetry"]["gpus"][0]["driver_version"],
        "new-driver"
    );
    assert_eq!(worker["inventory"][0]["model_id"], "exact");
    assert_eq!(worker["active_jobs"][0]["job_id"], job["id"]);
    assert_eq!(worker["active_jobs"][0]["vram_mb_reserved"], 100);
    assert!(!worker.to_string().contains("token_hash"));
    assert_eq!(fixture.get("/v1/admin/workers").await["workers"][0], worker);
    for data in [
        json!({"hostname":"bad\nhost"}),
        json!({"os_info":false}),
        json!({"telemetry":{"gpus":[{"name":"GPU","driver_version":"d","utilization_percent":101}]}}),
        json!({"telemetry":{"ram_total_bytes":10,"ram_available_bytes":11}}),
        json!({"telemetry":{"gpus":[{"name":"x".repeat(32769),"driver_version":"d"}]}}),
        json!({"telemetry":{"gpus":{}}}),
        json!({"telemetry":{"disk_free_bytes":-1}}),
    ] {
        assert!(
            fixture
                .cluster
                .heartbeat("PC01", &session, &data)
                .await
                .is_err()
        );
        let mut registration = Fixture::registration();
        registration
            .as_object_mut()
            .unwrap()
            .extend(data.as_object().unwrap().clone());
        assert!(
            fixture
                .cluster
                .register("PC01", &session, &registration)
                .await
                .is_err()
        );
    }
    assert_eq!(
        fixture.get("/v1/admin/workers/PC01").await,
        worker,
        "invalid heartbeat has no partial writes"
    );
    assert!(
        fixture
            .cluster
            .heartbeat("PC01", "fenced-session", &json!({"telemetry":{}}))
            .await
            .is_err()
    );
    fixture.cluster.heartbeat("PC01", &session, &json!({"runtime_healthy":true,"telemetry":{"gpus":null,"ram_total_bytes":null,"ram_available_bytes":null}})).await.unwrap();
    let unavailable = fixture.get("/v1/admin/workers/PC01").await;
    assert!(unavailable["gpu_model"].is_null());
    assert!(unavailable["capabilities_json"]["telemetry"]["gpus"].is_null());
    fixture
        .cluster
        .cancel("admin:token", job["id"].as_str().unwrap())
        .await
        .unwrap();
    assert_eq!(
        fixture.get("/v1/admin/workers/PC01").await["active_jobs"]
            .as_array()
            .unwrap()
            .len(),
        1,
        "cancellation holds lease pending acknowledgement"
    );
    fixture
        .frame(&assignment, "JOB_FAILED", 2, json!({"cancelled":true}))
        .await
        .unwrap();
    assert!(
        fixture.get("/v1/admin/workers/PC01").await["active_jobs"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    fixture
        .cluster
        .heartbeat("PC01", &session, &json!({"runtime_healthy":true}))
        .await
        .unwrap();
    fixture.job().await;
    let expired = fixture.cluster.reserve().await.unwrap().unwrap();
    let pool = fixture.db.pg_backend().unwrap().cluster_pool();
    let connection = pool.acquire().await.unwrap();
    connection
        .client()
        .execute(
            "UPDATE resource_leases SET expires_at=now()-interval '1 second' WHERE lease_id=$1",
            &[&expired["lease_id"].as_str().unwrap()],
        )
        .await
        .unwrap();
    drop(connection);
    assert!(
        fixture.get("/v1/admin/workers/PC01").await["active_jobs"]
            .as_array()
            .unwrap()
            .is_empty(),
        "expired lease is not current work"
    );
}

#[tokio::test]
async fn authenticated_user_catalogue_is_inference_only_and_revoked_sessions_fail_closed() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    let anonymous = fixture
        .router
        .clone()
        .oneshot(
            Request::get("/api/cluster/models")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(anonymous.status(), StatusCode::UNAUTHORIZED);

    let create_body = json!({
        "email":format!("chat-{}@example.test",protocol::identifier()),
        "password":"forest-local-fixture-password",
        "display_name":"Local chat fixture",
        "role":"user",
        "quotas":{"daily_jobs":10,"max_concurrent":2}
    });
    let created = fixture
        .router
        .clone()
        .oneshot(
            Request::post("/api/admin/users")
                .header("authorization", "Bearer dashboard-local-fixture-token")
                .header("content-type", "application/json")
                .body(Body::from(create_body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::CREATED);
    let created: Value =
        serde_json::from_slice(&to_bytes(created.into_body(), 1_048_576).await.unwrap()).unwrap();
    let user_id = created["id"].as_str().unwrap();

    let login_body = json!({
        "email":create_body["email"],
        "password":"forest-local-fixture-password"
    });
    let login = fixture
        .router
        .clone()
        .oneshot(
            Request::post("/api/cluster/auth/login")
                .header("host", "forest.test")
                .header("origin", "http://forest.test")
                .header("content-type", "application/json")
                .body(Body::from(login_body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(login.status(), StatusCode::OK);
    let cookie = login
        .headers()
        .get("set-cookie")
        .unwrap()
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_owned();
    let session: Value =
        serde_json::from_slice(&to_bytes(login.into_body(), 1_048_576).await.unwrap()).unwrap();
    assert_eq!(session["csrf_token"].as_str().is_some(), true);

    let response = fixture
        .router
        .clone()
        .oneshot(
            Request::get("/api/cluster/models")
                .header("host", "forest.test")
                .header("origin", "http://forest.test")
                .header("cookie", &cookie)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let response_status = response.status();
    let response_body = to_bytes(response.into_body(), 1_048_576).await.unwrap();
    assert_eq!(
        response_status,
        StatusCode::OK,
        "catalogue response: {}",
        String::from_utf8_lossy(&response_body)
    );
    let catalogue: Value = serde_json::from_slice(&response_body).unwrap();
    let model = catalogue["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|model| model["id"] == "cluster/exact@1")
        .unwrap();
    assert_eq!(model["workload"], "text");
    assert_eq!(model["available"], false);
    assert!(model.get("signature_b64").is_none());
    assert!(model.get("manifest_json").is_none());

    // This test verifies session invalidation after an account is disabled. The
    // admin API correctly requires a persisted, MFA-verified session for this
    // sensitive change, so update the fixture state directly instead.
    let pool = fixture.db.pg_backend().unwrap().cluster_pool();
    let connection = pool.acquire().await.unwrap();
    connection
        .client()
        .execute(
            "UPDATE users SET status='disabled' WHERE id=$1",
            &[&user_id],
        )
        .await
        .unwrap();
    drop(connection);
    let revoked = fixture
        .router
        .clone()
        .oneshot(
            Request::get("/api/cluster/models")
                .header("host", "forest.test")
                .header("origin", "http://forest.test")
                .header("cookie", cookie)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(revoked.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn real_attempt_events_measure_boundaries_and_keep_retry_and_missing_metrics_separate() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    let session = fixture.register().await;
    let job = fixture.job().await;
    let id = job["id"].as_str().unwrap();
    assert!(
        fixture.get(&format!("/v1/jobs/{id}")).await["attempts"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    tokio::time::sleep(std::time::Duration::from_millis(12)).await;
    let first = fixture.cluster.reserve().await.unwrap().unwrap();
    fixture
        .frame(&first, "JOB_ACCEPT", 1, json!({}))
        .await
        .unwrap();
    fixture
        .frame(
            &first,
            "TOKEN_BATCH",
            2,
            json!({"tokens":[{"choices":[{"delta":{"role":"assistant"}}]}]}),
        )
        .await
        .unwrap();
    let pending = fixture.get(&format!("/v1/jobs/{id}")).await;
    assert!(pending["attempts"][0]["queue_ms"].as_i64().unwrap() >= 10);
    assert!(
        pending["attempts"][0]["ttft_ms"].is_null(),
        "role-only chunk is not first token"
    );
    assert!(pending["attempts"][0]["tps"].is_null());
    fixture
        .frame(
            &first,
            "TOKEN_BATCH",
            3,
            json!({"tokens":[{"choices":[{"delta":{"content":"partial"}}]}]}),
        )
        .await
        .unwrap();
    fixture
        .frame(
            &first,
            "JOB_FAILED",
            4,
            json!({"reason":"fixture interruption"}),
        )
        .await
        .unwrap();
    fixture.cluster.tick().await.unwrap();
    fixture
        .cluster
        .heartbeat("PC01", &session, &json!({"runtime_healthy":true}))
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(12)).await;
    let second = fixture.cluster.reserve().await.unwrap().unwrap();
    fixture
        .frame(&second, "JOB_ACCEPT", 1, json!({}))
        .await
        .unwrap();
    let retried = fixture.get(&format!("/v1/jobs/{id}")).await;
    assert_eq!(retried["attempts"].as_array().unwrap().len(), 2);
    assert!(retried["attempts"][0]["ttft_ms"].is_number());
    assert!(
        retried["attempts"][1]["ttft_ms"].is_null(),
        "previous attempt token is not reused"
    );
    assert!(retried["attempts"][1]["worker_timing"].is_null());
    for timing in [
        json!({"inference_ms":-1}),
        json!({"load_ms":3600001}),
        json!({"first_token_ms":100,"inference_ms":10}),
        json!({"completion_tokens":11,"inference_ms":50}),
        json!({"tps":1000}),
        json!({"inference_ms":1.5}),
    ] {
        assert!(
            fixture
                .frame(
                    &second,
                    "JOB_COMPLETE",
                    2,
                    json!({"result":{"usage":{"completion_tokens":10}},"timing":timing})
                )
                .await
                .is_err()
        );
    }
    fixture
        .frame(
            &second,
            "TOKEN_BATCH",
            2,
            json!({"tokens":["final answer"]}),
        )
        .await
        .unwrap();
    fixture.frame(&second, "JOB_COMPLETE", 3, json!({"result":{"choices":[{"message":{"content":"final answer"}}],"usage":{"completion_tokens":10}},"timing":{"load_ms":4,"inference_ms":200,"first_token_ms":50,"generation_ms":140,"completion_tokens":10}})).await.unwrap();
    let complete = fixture.get(&format!("/v1/jobs/{id}")).await;
    assert_eq!(complete["status"], "SUCCEEDED");
    assert_eq!(complete["attempts"][1]["worker_timing"]["load_ms"], 4);
    assert_eq!(complete["attempts"][1]["tps"], 50.0);
    assert!(complete["attempts"][0]["worker_timing"].is_null());
    assert!(complete["attempts"][0]["tps"].is_null());
    let pool = fixture.db.pg_backend().unwrap().cluster_pool();
    let connection = pool.acquire().await.unwrap();
    let expected = connection.client().query_one("SELECT (EXTRACT(EPOCH FROM (r.created_at-q.created_at))*1000)::bigint FROM job_events q JOIN job_events r ON r.job_id=q.job_id AND r.payload_json->>'attempt_id'=$2 WHERE q.job_id=$1 AND q.payload_json->>'status'='QUEUED' AND r.payload_json->>'status'='RESERVED' ORDER BY q.id DESC LIMIT 1", &[&id,&second["attempt_id"].as_str().unwrap()]).await.unwrap().get::<_,i64>(0);
    assert_eq!(
        complete["attempts"][1]["queue_ms"], expected,
        "retry queue starts at latest durable QUEUED event"
    );
    let expected_ttft = connection.client().query_one("SELECT (EXTRACT(EPOCH FROM(t.created_at-r.created_at))*1000)::bigint FROM job_events t JOIN job_events r ON r.job_id=t.job_id AND r.payload_json->>'attempt_id'=$2 AND r.payload_json->>'status'='RESERVED' WHERE t.job_id=$1 AND t.attempt_id=$2 AND t.event_type='token' AND t.payload_json->>'_observed_text'='true' ORDER BY t.id LIMIT 1", &[&id,&second["attempt_id"].as_str().unwrap()]).await.unwrap().get::<_,i64>(0);
    assert_eq!(complete["attempts"][1]["ttft_ms"], expected_ttft);
    println!(
        "MASTER_MEASUREMENTS source=real_pg_router retry_queue_ms={expected} retry_ttft_ms={expected_ttft} supplied_worker_timing={}",
        complete["attempts"][1]["worker_timing"]
    );
    drop(connection);
    let no_usage = fixture.job().await;
    let third = fixture.cluster.reserve().await.unwrap().unwrap();
    fixture
        .frame(&third, "JOB_ACCEPT", 1, json!({}))
        .await
        .unwrap();
    fixture
        .frame(
            &third,
            "JOB_COMPLETE",
            2,
            json!({"result":{},"timing":{"inference_ms":20}}),
        )
        .await
        .unwrap();
    let unavailable = fixture
        .get(&format!("/v1/jobs/{}", no_usage["id"].as_str().unwrap()))
        .await;
    assert!(
        unavailable["attempts"][0]["tps"].is_null(),
        "no usage never invents a token count"
    );
    assert!(unavailable["attempts"][0]["ttft_ms"].is_null());
}

#[tokio::test]
async fn empty_tool_fragments_never_mark_master_first_output() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    fixture.register().await;
    let job = fixture.job().await;
    let id = job["id"].as_str().unwrap();
    let assignment = fixture.cluster.reserve().await.unwrap().unwrap();
    fixture
        .frame(&assignment, "JOB_ACCEPT", 1, json!({}))
        .await
        .unwrap();
    let empty = json!({"tokens":[
        {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0}]}}]},
        {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":""}}]}}]},
        {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"","type":"function","function":{"name":"","arguments":""}}]}}]}
    ]});
    fixture
        .frame(&assignment, "TOKEN_BATCH", 2, empty.clone())
        .await
        .unwrap();
    assert!(
        fixture.get(&format!("/v1/jobs/{id}")).await["attempts"][0]["ttft_ms"].is_null(),
        "empty tool fragments cannot start master TTFT"
    );
    fixture.frame(&assignment, "TOKEN_BATCH", 3, json!({"tokens":[{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{"}}]}}]}]})).await.unwrap();
    let first_output =
        fixture.get(&format!("/v1/jobs/{id}")).await["attempts"][0]["ttft_ms"].clone();
    assert!(first_output.is_number());
    fixture
        .frame(&assignment, "TOKEN_BATCH", 4, empty.clone())
        .await
        .unwrap();
    assert_eq!(
        fixture.get(&format!("/v1/jobs/{id}")).await["attempts"][0]["ttft_ms"],
        first_output
    );
    fixture.frame(&assignment, "TOKEN_BATCH", 5, json!({"tokens":[{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"}"}}]}}]}]})).await.unwrap();
    fixture
        .frame(&assignment, "TOKEN_BATCH", 6, empty)
        .await
        .unwrap();
    assert_eq!(
        fixture.get(&format!("/v1/jobs/{id}")).await["attempts"][0]["ttft_ms"],
        first_output
    );
    let events = fixture.cluster.events(id, 0).await.unwrap();
    let markers: Vec<_> = events
        .iter()
        .filter(|event| event["event_type"] == "token")
        .map(|event| event["payload_json"]["_observed_text"].clone())
        .collect();
    assert_eq!(
        markers,
        vec![
            json!(false),
            json!(true),
            json!(false),
            json!(true),
            json!(false)
        ]
    );
    fixture.frame(&assignment, "JOB_COMPLETE", 7, json!({"result":{"choices":[{"message":{"tool_calls":[{"id":"call-1","type":"function","function":{"name":"grow","arguments":"{}"}}]}}]}})).await.unwrap();
    let completed = fixture.get(&format!("/v1/jobs/{id}")).await;
    assert_eq!(completed["status"], "SUCCEEDED");
    assert_eq!(completed["attempts"][0]["ttft_ms"], first_output);
}
