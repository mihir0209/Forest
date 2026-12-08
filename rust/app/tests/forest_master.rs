use ninerouter::cluster::{Cluster, protocol::Frame};
use ninerouter::db_pg::{PgBackend, PgConfig};
use serde_json::json;
use std::sync::Arc;

fn root() -> std::path::PathBuf {
    let root = std::env::temp_dir().join(format!(
        "forest-master-{}-{}",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap()
    ));
    std::fs::create_dir_all(&root).unwrap();
    root
}

#[test]
fn protocol_rejects_unknown_version_type_missing_time_and_oversize() {
    for text in [
        r#"{"v":2,"type":"HEARTBEAT","session_id":"s","ts":"2026-12-03T00:00:00Z"}"#,
        r#"{"v":1,"type":"SURPRISE","session_id":"s","ts":"2026-12-03T00:00:00Z"}"#,
        r#"{"v":1,"type":"HEARTBEAT","session_id":"s"}"#,
    ] {
        assert!(Frame::decode(text).is_err());
    }
    assert!(Frame::decode(&" ".repeat(262145)).is_err());
}

#[tokio::test]
async fn durable_master_fences_enrollment_reservations_frames_cancel_and_recovery() {
    let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
        eprintln!("TEST_DATABASE_URL absent; cluster integration skipped");
        return;
    };
    let root = root();
    let config = PgConfig::new(&url, root.to_str(), false, Some(8)).unwrap();
    let backend = PgBackend::connect(config.clone()).unwrap();
    let pool = backend.cluster_pool();
    let cluster = Cluster::new(Some(pool.clone()));
    assert!(!cluster.is_ready());
    cluster.recover().await.unwrap();
    assert!(cluster.is_ready());
    let second = Cluster::new(Some(pool.clone()));
    assert!(
        second.recover().await.is_err(),
        "a second master must not fence the live owner"
    );
    let mut connection = pool.acquire().await.unwrap();
    connection.client_mut().batch_execute("INSERT INTO model_versions(id,model_id,version,workload,runtime,manifest_json,manifest_sha256,signature_b64,min_vram_mb,min_disk_bytes,runtime_version) VALUES('m1','exact','1','text','llama.cpp','{}','sha256','signature',100,10,'r1');").await.unwrap();
    drop(connection);
    let enrollment = cluster.enroll("PC01", "admin").await.unwrap();
    assert!(cluster.connect_worker("PC01", "invalid").await.is_err());
    let auth = cluster.connect_worker("PC01", &enrollment).await.unwrap();
    assert!(auth.reconnect_token.is_some());
    assert!(cluster.connect_worker("PC01", &enrollment).await.is_err());
    let reconnect = auth.reconnect_token.unwrap();
    let register = json!({"models":[{"model_id":"exact","version":"1","manifest_sha256":"sha256","runtime_version":"r1","verified":true,"is_loaded":true}],"vram_total_mb":1024,"vram_free_mb":1024,"disk_free_bytes":10000,"capacity":1,"runtime_healthy":true});
    cluster
        .register("PC01", &auth.session_id, &register)
        .await
        .unwrap();
    let request = json!({"workload":"text","model_id":"exact","model_version":"1","input":{"prompt":"hello"},"deadline_seconds":60});
    let first = cluster
        .submit("owner", Some("key"), &request)
        .await
        .unwrap();
    assert_eq!(
        first["id"],
        cluster
            .submit("owner", Some("key"), &request)
            .await
            .unwrap()["id"]
    );
    let mut changed = request.clone();
    changed["input"] = json!({"prompt":"other"});
    assert!(
        cluster
            .submit("owner", Some("key"), &changed)
            .await
            .is_err()
    );
    cluster
        .submit("owner", Some("key2"), &request)
        .await
        .unwrap();
    for index in 0..64 {
        cluster
            .submit(&format!("contender-{index}"), None, &request)
            .await
            .unwrap();
    }
    let (left, right) = tokio::join!(cluster.reserve(), cluster.reserve());
    let assigned: Vec<_> = [left.unwrap(), right.unwrap()]
        .into_iter()
        .flatten()
        .collect();
    assert_eq!(
        assigned.len(),
        1,
        "one worker slot cannot be double reserved"
    );
    let assignment = &assigned[0];
    chrono::DateTime::parse_from_rfc3339(assignment["deadline_at"].as_str().unwrap()).unwrap();
    let job = assignment["job_id"].as_str().unwrap();
    let attempt = assignment["attempt_id"].as_str().unwrap();
    let lease = assignment["lease_id"].as_str().unwrap();
    let frame = |kind: &str, seq: i64| {
        Frame::decode(&json!({"v":1,"type":kind,"session_id":auth.session_id,"ts":chrono::Utc::now().to_rfc3339(),"seq":seq,"job_id":job,"attempt_id":attempt,"lease_id":lease,"tokens":["hello"]}).to_string()).unwrap()
    };
    assert!(
        cluster
            .apply_frame("PC01", &frame("JOB_ACCEPT", 1))
            .await
            .unwrap()
    );
    assert!(
        cluster
            .apply_frame("PC01", &frame("TOKEN_BATCH", 2))
            .await
            .unwrap()
    );
    assert!(
        !cluster
            .apply_frame("PC01", &frame("TOKEN_BATCH", 2))
            .await
            .unwrap()
    );
    assert!(
        cluster
            .apply_frame("PC01", &frame("TOKEN_BATCH", 4))
            .await
            .is_err()
    );
    let mut wrong_lease = frame("JOB_PROGRESS", 3);
    wrong_lease.data["lease_id"] = json!("wrong-lease");
    assert!(cluster.apply_frame("PC01", &wrong_lease).await.is_err());
    cluster.cancel("owner", job).await.unwrap();
    assert!(
        cluster.reserve().await.unwrap().is_none(),
        "cancel cannot release an unacknowledged lease"
    );
    assert!(
        cluster
            .apply_frame("PC01", &frame("JOB_COMPLETE", 3))
            .await
            .is_err()
    );
    let mut ack = frame("JOB_FAILED", 3);
    ack.data["cancelled"] = json!(true);
    cluster.apply_frame("PC01", &ack).await.unwrap();
    cluster
        .heartbeat(
            "PC01",
            &auth.session_id,
            &json!({"runtime_healthy":true,"loaded_models":[]}),
        )
        .await
        .unwrap();
    assert!(cluster.reserve().await.unwrap().is_some());
    let new_auth = cluster.connect_worker("PC01", &reconnect).await.unwrap();
    assert!(
        cluster
            .heartbeat("PC01", &auth.session_id, &json!({}))
            .await
            .is_err()
    );
    cluster
        .register("PC01", &new_auth.session_id, &register)
        .await
        .unwrap();
    cluster.tick().await.unwrap();
    let events = cluster.events(job, 0).await.unwrap();
    let last = events.last().unwrap()["id"].as_i64().unwrap();
    assert!(cluster.events(job, last).await.unwrap().is_empty());
    cluster.revoke("PC01", "admin").await.unwrap();
    assert!(cluster.connect_worker("PC01", &reconnect).await.is_err());
    drop(cluster);
    drop(second);
    let recovered = Cluster::new(Some(pool.clone()));
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            if recovered.recover().await.is_ok() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let connection = pool.acquire().await.unwrap();
    let active: i64 = connection
        .client()
        .query_one(
            "SELECT count(*) FROM worker_sessions WHERE status='active'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(active, 0);
    drop(recovered);
    drop(backend);
    connection
        .client()
        .batch_execute(&format!(
            "DROP SCHEMA \"{}\" CASCADE",
            config.schema.unwrap()
        ))
        .await
        .unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

fn inventory() -> serde_json::Value {
    json!({"models":[{"model_id":"exact","version":"1","manifest_sha256":"sha256","runtime_version":"r1","verified":true,"is_loaded":true}],"vram_total_mb":1024,"vram_free_mb":1024,"disk_free_bytes":10000,"capacity":1,"runtime_healthy":true})
}

#[tokio::test]
async fn embedding_master_validates_profile_identity_session_sequence_and_result_caps() {
    let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
        return;
    };
    let root = root();
    let config = PgConfig::new(&url, root.to_str(), false, Some(8)).unwrap();
    let backend = PgBackend::connect(config.clone()).unwrap();
    let pool = backend.cluster_pool();
    let cluster = Cluster::new(Some(pool.clone()));
    cluster.recover().await.unwrap();
    let connection = pool.acquire().await.unwrap();
    connection.client().batch_execute("INSERT INTO model_versions(id,model_id,version,workload,runtime,manifest_json,manifest_sha256,signature_b64,min_vram_mb,min_disk_bytes,runtime_version) VALUES('emb','emb','1','embedding','llama.cpp','{}','sha256','signature',100,10,'r1');").await.unwrap();
    let enrollment = cluster.enroll("PC01", "admin").await.unwrap();
    let auth = cluster.connect_worker("PC01", &enrollment).await.unwrap();
    let mut register = inventory();
    register["models"][0]["model_id"] = json!("emb");
    assert!(
        cluster
            .register("PC01", &auth.session_id, &register)
            .await
            .is_err(),
        "Old text inventory cannot claim embedding availability"
    );
    register["models"][0]["workload"] = json!("embedding");
    connection
        .client()
        .execute(
            "UPDATE model_versions SET runtime='comfyui' WHERE model_id='emb'",
            &[],
        )
        .await
        .unwrap();
    assert!(
        cluster
            .register("PC01", &auth.session_id, &register)
            .await
            .is_err()
    );
    connection
        .client()
        .execute(
            "UPDATE model_versions SET runtime='llama.cpp' WHERE model_id='emb'",
            &[],
        )
        .await
        .unwrap();
    cluster
        .register("PC01", &auth.session_id, &register)
        .await
        .unwrap();
    let request = json!({"workload":"embedding","model_id":"emb","model_version":"1","input":{"model":"cluster/emb@1","input":["tree","forest"],"dimensions":3}});
    let mut invalid = request.clone();
    invalid["input"]["input"] = json!(vec!["x"; 33]);
    assert!(cluster.submit("owner", None, &invalid).await.is_err());
    let job = cluster.submit("owner", None, &request).await.unwrap();
    let id = job["id"].as_str().unwrap();
    assert!(cluster.job("different-owner", id).await.is_err());
    assert!(cluster.cancel("different-owner", id).await.is_err());
    let assignment = cluster.reserve().await.unwrap().unwrap();
    let frame = |kind: &str, seq: i64| {
        Frame::decode(&ninerouter::cluster::protocol::envelope(kind,&auth.session_id,json!({"job_id":id,"attempt_id":assignment["attempt_id"],"lease_id":assignment["lease_id"],"seq":seq})).to_string()).unwrap()
    };
    cluster
        .apply_frame("PC01", &frame("JOB_ACCEPT", 1))
        .await
        .unwrap();
    let valid = json!({"object":"list","model":"cluster/emb@1","data":[{"object":"embedding","index":0,"embedding":[0.25,-0.5,0.75]},{"object":"embedding","index":1,"embedding":[0.25,-0.5,0.75]}],"usage":{"prompt_tokens":4,"total_tokens":4}});
    let mut complete = frame("JOB_COMPLETE", 2);
    complete.data["result"] = valid.clone();
    assert!(cluster.apply_frame("PC02", &complete).await.is_err());
    for field in ["attempt_id", "lease_id"] {
        let mut bad = complete.clone();
        bad.data[field] = json!("wrong");
        assert!(cluster.apply_frame("PC01", &bad).await.is_err(), "{field}");
    }
    let mut stale = complete.clone();
    stale.session_id = "stale-session".into();
    assert!(cluster.apply_frame("PC01", &stale).await.is_err());
    let mut token = frame("TOKEN_BATCH", 2);
    token.data["tokens"] = json!(["forbidden"]);
    assert!(cluster.apply_frame("PC01", &token).await.is_err());
    for pointer in [
        "/model",
        "/data/0/index",
        "/data/0/embedding",
        "/data",
        "/usage/total_tokens",
    ] {
        let mut bad = complete.clone();
        *bad.data["result"].pointer_mut(pointer).unwrap() = match pointer {
            "/model" => json!("cluster/other@1"),
            "/data/0/index" => json!(1),
            "/data/0/embedding" => json!(vec![0.1; 4097]),
            "/data" => json!([]),
            _ => json!(999),
        };
        assert!(
            cluster.apply_frame("PC01", &bad).await.is_err(),
            "{pointer}"
        );
    }
    let mut oversized = complete.clone();
    oversized.data["result"]["extra"] = json!("x".repeat(196609));
    assert!(cluster.apply_frame("PC01", &oversized).await.is_err());
    assert_eq!(cluster.job("owner", id).await.unwrap()["status"], "RUNNING");
    assert!(cluster.apply_frame("PC01", &complete).await.unwrap());
    assert!(
        cluster.apply_frame("PC01", &complete).await.is_err(),
        "Released terminal lease cannot settle twice"
    );
    assert_eq!(
        cluster.job("owner", id).await.unwrap()["result_json"],
        valid
    );
    let events = cluster.events(id, 0).await.unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event["event_type"] == "complete")
            .count(),
        1
    );
    drop(cluster);
    drop(backend);
    connection
        .client()
        .batch_execute(&format!(
            "DROP SCHEMA \"{}\" CASCADE",
            config.schema.unwrap()
        ))
        .await
        .unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn retry_resets_tokens_before_assignment_and_enforces_attempt_deadline_and_quotas() {
    let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
        return;
    };
    let root = root();
    let config = PgConfig::new(&url, root.to_str(), false, Some(8)).unwrap();
    let backend = PgBackend::connect(config.clone()).unwrap();
    let pool = backend.cluster_pool();
    let cluster = Cluster::new(Some(pool.clone()));
    cluster.recover().await.unwrap();
    let connection = pool.acquire().await.unwrap();
    connection.client().batch_execute("INSERT INTO model_versions(id,model_id,version,workload,runtime,manifest_json,manifest_sha256,signature_b64,min_vram_mb,min_disk_bytes,runtime_version) VALUES('m1','exact','1','text','llama.cpp','{}','sha256','signature',100,10,'r1');").await.unwrap();
    let enrollment = cluster.enroll("PC01", "admin").await.unwrap();
    let auth = cluster.connect_worker("PC01", &enrollment).await.unwrap();
    let mut unknown = inventory();
    unknown["models"][0]["version"] = json!("other");
    assert!(
        cluster
            .register("PC01", &auth.session_id, &unknown)
            .await
            .is_err()
    );
    cluster
        .register("PC01", &auth.session_id, &inventory())
        .await
        .unwrap();
    let request = json!({"workload":"text","model_id":"exact","model_version":"1","input":{"prompt":"hello"},"deadline_seconds":60});
    let job = cluster.submit("owner", None, &request).await.unwrap();
    let id = job["id"].as_str().unwrap();
    connection
        .client()
        .execute("UPDATE jobs SET max_attempts=2 WHERE id=$1", &[&id])
        .await
        .unwrap();
    connection
        .client()
        .batch_execute("UPDATE workers SET runtime_healthy=false")
        .await
        .unwrap();
    assert!(cluster.reserve().await.unwrap().is_none());
    cluster
        .heartbeat("PC01", &auth.session_id, &json!({"runtime_healthy":true}))
        .await
        .unwrap();
    let assignment = cluster.reserve().await.unwrap().unwrap();
    for (kind, seq) in [("JOB_ACCEPT", 1), ("TOKEN_BATCH", 2)] {
        let mut frame = assignment.clone();
        frame["v"] = json!(1);
        frame["type"] = json!(kind);
        frame["ts"] = json!(chrono::Utc::now().to_rfc3339());
        frame["seq"] = json!(seq);
        frame["tokens"] = json!(["partial"]);
        cluster
            .apply_frame("PC01", &Frame::decode(&frame.to_string()).unwrap())
            .await
            .unwrap();
    }
    connection
        .client()
        .batch_execute("UPDATE resource_leases SET expires_at=now()-interval '1 second'")
        .await
        .unwrap();
    cluster.tick().await.unwrap();
    assert_eq!(cluster.job("owner", id).await.unwrap()["status"], "QUEUED");
    let events = cluster.events(id, 0).await.unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event["event_type"] == "reset")
            .count(),
        1
    );
    assert_eq!(events.last().unwrap()["payload_json"]["status"], "QUEUED");
    assert!(
        cluster.reserve().await.unwrap().is_none(),
        "lease expiry must require fresh runtime health before retry admission"
    );
    cluster
        .heartbeat(
            "PC01",
            &auth.session_id,
            &json!({"runtime_healthy":true,"loaded_models":[]}),
        )
        .await
        .unwrap();
    let second = cluster.reserve().await.unwrap().unwrap();
    assert_ne!(assignment["attempt_id"], second["attempt_id"]);
    let mut stale = assignment.clone();
    stale["v"] = json!(1);
    stale["type"] = json!("JOB_COMPLETE");
    stale["ts"] = json!(chrono::Utc::now().to_rfc3339());
    stale["seq"] = json!(3);
    assert!(
        cluster
            .apply_frame("PC01", &Frame::decode(&stale.to_string()).unwrap())
            .await
            .is_err()
    );
    let mut failed = second.clone();
    failed["v"] = json!(1);
    failed["type"] = json!("JOB_FAILED");
    failed["ts"] = json!(chrono::Utc::now().to_rfc3339());
    failed["seq"] = json!(1);
    cluster
        .apply_frame("PC01", &Frame::decode(&failed.to_string()).unwrap())
        .await
        .unwrap();
    cluster.tick().await.unwrap();
    assert_eq!(cluster.job("owner", id).await.unwrap()["status"], "FAILED");
    let deadline = cluster.submit("owner", None, &request).await.unwrap();
    let deadline_id = deadline["id"].as_str().unwrap();
    connection
        .client()
        .execute(
            "UPDATE jobs SET deadline_at=now()-interval '1 second' WHERE id=$1",
            &[&deadline_id],
        )
        .await
        .unwrap();
    cluster.tick().await.unwrap();
    assert_eq!(
        cluster.job("owner", deadline_id).await.unwrap()["status"],
        "FAILED"
    );
    connection
        .client()
        .execute(
            "UPDATE users SET quota_policy_json='{\"daily_jobs\":2}' WHERE id='owner'",
            &[],
        )
        .await
        .unwrap();
    assert!(
        cluster
            .submit("owner", None, &request)
            .await
            .unwrap_err()
            .to_string()
            .contains("daily quota")
    );
    assert!(cluster.job("other-owner", id).await.is_err());
    drop(cluster);
    drop(backend);
    connection
        .client()
        .batch_execute(&format!(
            "DROP SCHEMA \"{}\" CASCADE",
            config.schema.unwrap()
        ))
        .await
        .unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

fn state(
    db: Arc<ninerouter::db::Database>,
    config: Arc<ninerouter::config::Config>,
) -> ninerouter::routes::AppState {
    let tracker = ninerouter::combo_router::ComboTracker::new();
    ninerouter::routes::AppState {
        db,
        config: config.clone(),
        proxy: Arc::new(ninerouter::proxy::ProxyService::new()),
        original: ninerouter::original::Original::empty(),
        combo_tracker: tracker.clone(),
        token_cache: ninerouter::cache::TokenCache::default(),
        circuit_breaker: tracker.circuit_breakers.clone(),
        console_buffer: ninerouter::routes::ConsoleLogBuffer::new(),
        rate_limiter: Arc::new(ninerouter::ratelimit::RateLimiter::from_config(&config)),
    }
}

#[tokio::test]
async fn unavailable_cluster_and_admin_routes_never_inherit_default_open_gateway_auth() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;
    let db = ninerouter::db::Database::open_in_memory().unwrap();
    let config = Arc::new(ninerouter::config::Config {
        jwt_secret: "forest-http-test".into(),
        ..Default::default()
    });
    let router = ninerouter::routes::create_router(state(db, config.clone()));
    for path in ["/v1/admin/workers", "/v1/jobs"] {
        let response = router
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), 401);
    }
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/ready")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 503);
    let jwt = ninerouter::auth::create_dashboard_jwt(&config.jwt_secret);
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/workers")
                .header("authorization", format!("Bearer {jwt}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 503);
    let response = router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/admin/workers/enroll")
                .header("host", "localhost")
                .header("origin", "https://evil.example")
                .header("cookie", format!("auth_token={jwt}"))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"worker_id":"PC01"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 403);
}

#[tokio::test]
async fn loopback_worker_auth_register_reconnect_and_sse_resume_are_durable() {
    use axum::{body::Body, http::Request};
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::{
        connect_async,
        tungstenite::{Message, client::IntoClientRequest},
    };
    use tower::ServiceExt;
    let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
        return;
    };
    let root = root();
    let config = Arc::new(ninerouter::config::Config {
        data_dir: root.clone(),
        jwt_secret: "forest-loopback-jwt".into(),
        ..Default::default()
    });
    let db = ninerouter::db::Database::open_postgres(&config, &url).unwrap();
    let pool = db.pg_backend().unwrap().cluster_pool();
    let cluster = Cluster::new(Some(pool.clone()));
    cluster.recover().await.unwrap();
    let router =
        ninerouter::cluster::api::router(state(db.clone(), config.clone()), cluster.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn({
        let router = router.clone();
        async move {
            axum::serve(listener, router).await.unwrap();
        }
    });
    let token = cluster.enroll("PC01", "admin").await.unwrap();
    let endpoint = format!("ws://{address}/ws/v1/workers");
    let mut unsafe_request = endpoint.clone().into_client_request().unwrap();
    unsafe_request
        .headers_mut()
        .insert("origin", format!("http://{address}").parse().unwrap());
    assert!(connect_async(unsafe_request).await.is_err());
    assert!(
        connect_async(format!("{endpoint}?token=forbidden"))
            .await
            .is_err()
    );
    let (mut socket, _) = connect_async(&endpoint).await.unwrap();
    socket.send(Message::Text(json!({"v":1,"type":"AUTH","session_id":"","ts":chrono::Utc::now().to_rfc3339(),"worker_id":"PC01","token":token}).to_string().into())).await.unwrap();
    let welcome: serde_json::Value =
        serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(welcome["type"], "AUTH_OK");
    let session = welcome["session_id"].as_str().unwrap();
    let reconnect = welcome["reconnect_token"].as_str().unwrap();
    let register = json!({"v":1,"type":"REGISTER","session_id":session,"ts":chrono::Utc::now().to_rfc3339(),"models":[],"vram_total_mb":1024,"vram_free_mb":1024,"disk_free_bytes":10000,"capacity":1,"runtime_healthy":true});
    socket
        .send(Message::Text(register.to_string().into()))
        .await
        .unwrap();
    let reconcile: serde_json::Value =
        serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(reconcile["type"], "RECONCILE");
    socket
        .send(Message::Pong(b"valid-control-pong".to_vec().into()))
        .await
        .unwrap();
    socket.send(Message::Text(json!({"v":1,"type":"HEARTBEAT","session_id":session,"ts":chrono::Utc::now().to_rfc3339()}).to_string().into())).await.unwrap();
    let renewal: serde_json::Value =
        serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(renewal["type"], "LEASE_RENEW");
    let mut request = endpoint.clone().into_client_request().unwrap();
    request.headers_mut().insert(
        "authorization",
        format!("Bearer {reconnect}").parse().unwrap(),
    );
    request
        .headers_mut()
        .insert("x-worker-id", "PC01".parse().unwrap());
    let (mut new_socket, _) = connect_async(request).await.unwrap();
    let new_welcome: serde_json::Value =
        serde_json::from_str(new_socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    let new_session = new_welcome["session_id"].as_str().unwrap();
    let old_closed = tokio::time::timeout(std::time::Duration::from_secs(2), socket.next())
        .await
        .unwrap();
    assert!(old_closed.is_none() || old_closed.unwrap().unwrap().is_close());
    let connection = pool.acquire().await.unwrap();
    connection.client().batch_execute("INSERT INTO model_versions(id,model_id,version,workload,runtime,manifest_json,manifest_sha256,signature_b64,min_vram_mb,min_disk_bytes,runtime_version) VALUES('m1','exact','1','text','llama.cpp','{}','sha256','signature',100,10,'r1')").await.unwrap();
    let request = json!({"workload":"text","model_id":"exact","model_version":"1","input":"hello"});
    let job = cluster
        .submit("admin:dashboard", None, &request)
        .await
        .unwrap();
    let id = job["id"].as_str().unwrap();
    let initial = cluster.events(id, 0).await.unwrap();
    let cursor = initial[0]["id"].as_i64().unwrap();
    cluster.cancel("admin:dashboard", id).await.unwrap();
    let credential = "master-fixture-secure-credential";
    let hash = bcrypt::hash(credential, bcrypt::DEFAULT_COST).unwrap();
    connection.client().execute("UPDATE users SET email='master-admin@example.test',password_hash=$1 WHERE id='admin:dashboard'", &[&hash]).await.unwrap();
    connection.client().execute("INSERT INTO user_roles(user_id,role_id)VALUES('admin:dashboard','admin') ON CONFLICT DO NOTHING", &[]).await.unwrap();
    let login = ninerouter::routes::create_router(state(db.clone(), config.clone()))
        .oneshot(
            Request::post("/api/cluster/auth/login")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"email":"master-admin@example.test","password":credential}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(login.status(), 200);
    let login: serde_json::Value = serde_json::from_slice(
        &axum::body::to_bytes(login.into_body(), 1_000_000)
            .await
            .unwrap(),
    )
    .unwrap();
    let jwt = login["token"].as_str().unwrap();
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/jobs/{id}/events"))
                .header("authorization", format!("Bearer {jwt}"))
                .header("last-event-id", cursor.to_string())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let body = axum::body::to_bytes(response.into_body(), 1_000_000)
        .await
        .unwrap();
    let text = std::str::from_utf8(&body).unwrap();
    assert!(text.contains("CANCELLED"));
    assert!(!text.contains("QUEUED"));
    let response = router
        .oneshot(
            Request::builder()
                .uri(format!("/v1/jobs/{id}/events"))
                .header("authorization", format!("Bearer {jwt}"))
                .header("last-event-id", "-1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 400);
    let mut registration = inventory();
    registration["v"] = json!(1);
    registration["type"] = json!("REGISTER");
    registration["session_id"] = json!(new_session);
    registration["ts"] = json!(chrono::Utc::now().to_rfc3339());
    new_socket
        .send(Message::Text(registration.to_string().into()))
        .await
        .unwrap();
    let reconciled: serde_json::Value =
        serde_json::from_str(new_socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(reconciled["type"], "RECONCILE");
    new_socket
        .send(Message::Pong(b"registered-pong".to_vec().into()))
        .await
        .unwrap();
    new_socket
        .send(Message::Text(
            ninerouter::cluster::protocol::envelope(
                "HEARTBEAT",
                new_session,
                json!({"runtime_healthy":true}),
            )
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let renewed: serde_json::Value =
        serde_json::from_str(new_socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(renewed["type"], "LEASE_RENEW");
    let streaming = cluster
        .submit("admin:dashboard", None, &request)
        .await
        .unwrap();
    let streaming_id = streaming["id"].as_str().unwrap();
    let assignment = cluster.reserve().await.unwrap().unwrap();
    assert_eq!(assignment["job_id"], streaming_id);
    let mut stale = assignment.clone();
    stale["session_id"] = json!(session);
    stale["seq"] = json!(1);
    let stale = ninerouter::cluster::protocol::envelope("JOB_ACCEPT", session, stale);
    assert!(
        cluster
            .apply_frame("PC01", &Frame::decode(&stale.to_string()).unwrap())
            .await
            .is_err()
    );
    let stream_router =
        ninerouter::cluster::api::router(state(db.clone(), config.clone()), cluster.clone());
    let stream_response = stream_router
        .oneshot(
            Request::builder()
                .uri(format!("/v1/jobs/{streaming_id}/events"))
                .header("authorization", format!("Bearer {jwt}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stream_response.status(), 200);
    let collecting = tokio::spawn(async move {
        axum::body::to_bytes(stream_response.into_body(), 4_000_000)
            .await
            .unwrap()
    });
    for seq in 1..=302 {
        let kind = if seq == 1 {
            "JOB_ACCEPT"
        } else if seq == 302 {
            "JOB_COMPLETE"
        } else {
            "TOKEN_BATCH"
        };
        let mut frame = assignment.clone();
        frame["v"] = json!(1);
        frame["type"] = json!(kind);
        frame["session_id"] = json!(new_session);
        frame["ts"] = json!(chrono::Utc::now().to_rfc3339());
        frame["seq"] = json!(seq);
        frame["tokens"] = json!([format!("token-{seq}")]);
        frame["result"] = json!({"text":"complete"});
        new_socket
            .send(Message::Text(frame.to_string().into()))
            .await
            .unwrap();
    }
    let body = tokio::time::timeout(std::time::Duration::from_secs(10), collecting)
        .await
        .unwrap()
        .unwrap();
    let text = std::str::from_utf8(&body).unwrap();
    assert_eq!(text.matches("event: token").count(), 300);
    assert_eq!(text.matches("event: complete").count(), 1);
    let ids: Vec<i64> = text
        .lines()
        .filter_map(|line| {
            line.strip_prefix("id: ")
                .map(|number| number.parse().unwrap())
        })
        .collect();
    assert!(ids.windows(2).all(|pair| pair[0] < pair[1]));
    assert_eq!(
        cluster.job("admin:dashboard", streaming_id).await.unwrap()["status"],
        "SUCCEEDED"
    );
    cluster.revoke("PC01", "admin").await.unwrap();
    let _ = new_socket.close(None).await;
    server.abort();
    let _ = server.await;
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while Arc::strong_count(&cluster) > 1 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    drop(cluster);
    drop(db);
    connection
        .client()
        .batch_execute(&format!(
            "DROP SCHEMA \"{}\" CASCADE",
            pool.config().schema.as_ref().unwrap()
        ))
        .await
        .unwrap();
    std::fs::remove_dir_all(root).unwrap();
}
