use super::super::media_storage::fixture::StorageFixture;
use super::*;
use crate::cluster::protocol::Frame;
use crate::{
    config::Config,
    db::{ApiKey, Database},
    worker::{
        comfyui::{Artifact, upload_artifacts},
        config::WorkerConfig,
    },
};
use std::sync::atomic::Ordering;

pub(crate) fn state(db: Arc<Database>, config: Arc<Config>) -> AppState {
    let tracker = crate::combo_router::ComboTracker::new();
    AppState {
        db,
        config: config.clone(),
        proxy: Arc::new(crate::proxy::ProxyService::new()),
        original: crate::original::Original::empty(),
        combo_tracker: tracker.clone(),
        token_cache: Default::default(),
        circuit_breaker: tracker.circuit_breakers.clone(),
        console_buffer: Default::default(),
        rate_limiter: Arc::new(crate::ratelimit::RateLimiter::from_config(&config)),
    }
}

#[tokio::test]
async fn grant_waits_for_session_before_locking_attempt_and_lease() {
    let Ok(database_url) = std::env::var("TEST_DATABASE_URL") else {
        eprintln!("TEST_DATABASE_URL absent; media lock regression skipped");
        return;
    };
    let root = std::env::temp_dir().join(format!("forest-media-lock-{}", protocol::identifier()));
    let config = Config {
        data_dir: root,
        ..Default::default()
    };
    let db = Database::open_postgres(&config, &database_url).unwrap();
    let pool = db.pg_backend().unwrap().cluster_pool();
    let cluster = Cluster::new(Some(pool.clone()));
    cluster.recover().await.unwrap();
    let connection = pool.acquire().await.unwrap();
    connection.client().batch_execute("INSERT INTO model_versions(id,model_id,version,workload,runtime,manifest_json,manifest_sha256,signature_b64,min_vram_mb,min_disk_bytes,runtime_version) VALUES('image-model','approved-image','1','image','comfyui','{}','signed-digest','signature',100,10,'pinned-runtime')").await.unwrap();
    drop(connection);
    let enrollment = cluster.enroll("PC01", "admin").await.unwrap();
    let auth = cluster.connect_worker("PC01", &enrollment).await.unwrap();
    let token = auth.reconnect_token.unwrap();
    let session = auth.session_id;
    cluster.register("PC01", &session, &json!({"models":[{"model_id":"approved-image","version":"1","manifest_sha256":"signed-digest","runtime_version":"pinned-runtime","verified":true,"is_loaded":true}],"vram_total_mb":1024,"vram_free_mb":1024,"disk_free_bytes":10000,"capacity":1,"runtime_healthy":true})).await.unwrap();
    let job = cluster.submit("owner:lock-regression", None, &json!({"workload":"image","model_id":"approved-image","model_version":"1","input":{"prompt":"image"},"deadline_seconds":120})).await.unwrap();
    let assignment = cluster.reserve().await.unwrap().unwrap();
    let job_id = job["id"].as_str().unwrap();
    let attempt = assignment["attempt_id"].as_str().unwrap();
    let accepted = Frame::decode(&json!({"v":1,"type":"JOB_ACCEPT","session_id":session,"ts":chrono::Utc::now().to_rfc3339(),"job_id":job_id,"attempt_id":attempt,"lease_id":assignment["lease_id"],"seq":1}).to_string()).unwrap();
    cluster.apply_frame("PC01", &accepted).await.unwrap();
    let fixture = StorageFixture::start().await;
    let storage = fixture.storage();
    let mut blocker = pool.acquire().await.unwrap();
    let transaction = blocker.client_mut().transaction().await.unwrap();
    crate::cluster::store::session_guard(&transaction, &cluster.owner, "PC01", &session, true)
        .await
        .unwrap();
    let blocker_pid: i32 = transaction
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let request = UploadRequest {
        job_id: job_id.to_owned(),
        attempt_id: attempt.to_owned(),
        sha256: "0".repeat(64),
        bytes: 24,
        resource_type: "image".into(),
        format: "png".into(),
        artifact_index: 0,
    };
    let grant_cluster = cluster.clone();
    let grant_session = session.clone();
    let grant = tokio::spawn(async move {
        grant_cluster
            .create_media_grant(&storage, "PC01", &grant_session, &token, request)
            .await
    });
    let observer = pool.acquire().await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let waiting: bool = observer.client().query_one("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)) AND query LIKE 'SELECT s.session_id FROM worker_sessions%')", &[&blocker_pid]).await.unwrap().get(0);
            if waiting {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("grant must reach the held current-session lock");
    let lease_locks_available = transaction
        .query_one(
            "SELECT a.attempt_id FROM job_attempts a JOIN resource_leases l USING(attempt_id) WHERE a.attempt_id=$1 FOR UPDATE OF a,l NOWAIT",
            &[&attempt],
        )
        .await
        .is_ok();
    transaction.rollback().await.unwrap();
    drop(blocker);
    drop(observer);
    let heartbeat_data = json!({"runtime_healthy":false});
    let (grant, heartbeat) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(grant, cluster.heartbeat("PC01", &session, &heartbeat_data))
    })
    .await
    .expect("grant and heartbeat must both complete without a deadlock");
    grant.unwrap().unwrap();
    let renewed = heartbeat.unwrap();
    assert_eq!(renewed["leases"][0]["attempt_id"], attempt);
    assert!(
        lease_locks_available,
        "grant waiting on the heartbeat session lock must not hold attempt or lease locks"
    );
}

#[tokio::test]
async fn durable_http_media_grants_bind_identity_quota_bytes_and_owner_delivery() {
    let Ok(database_url) = std::env::var("TEST_DATABASE_URL") else {
        eprintln!("TEST_DATABASE_URL absent; media integration skipped");
        return;
    };
    let root = std::env::temp_dir().join(format!("forest-media-{}", protocol::identifier()));
    std::fs::create_dir_all(&root).unwrap();
    let config = Arc::new(Config {
        data_dir: root.clone(),
        ..Default::default()
    });
    let db = Database::open_postgres(&config, &database_url).unwrap();
    let pool = db.pg_backend().unwrap().cluster_pool();
    let cluster = Cluster::new(Some(pool.clone()));
    cluster.recover().await.unwrap();
    let connection = pool.acquire().await.unwrap();
    connection.client().batch_execute("INSERT INTO model_versions(id,model_id,version,workload,runtime,manifest_json,manifest_sha256,signature_b64,min_vram_mb,min_disk_bytes,runtime_version) VALUES('image-model','approved-image','1','image','comfyui','{}','signed-digest','signature',100,10,'pinned-runtime')").await.unwrap();
    drop(connection);
    for (id, key, owner) in [("alice", "sk-alice", "alice"), ("bob", "sk-bob", "bob")] {
        db.save_api_key(&ApiKey {
            id: id.into(),
            key: key.into(),
            owner_ref: Some(owner.into()),
            ..Default::default()
        })
        .unwrap();
    }
    let enrollment = cluster.enroll("PC01", "admin").await.unwrap();
    let auth = cluster.connect_worker("PC01", &enrollment).await.unwrap();
    let token = auth.reconnect_token.unwrap();
    let session = auth.session_id;
    cluster.register("PC01",&session,&json!({"models":[{"model_id":"approved-image","version":"1","manifest_sha256":"signed-digest","runtime_version":"pinned-runtime","verified":true,"is_loaded":true}],"vram_total_mb":1024,"vram_free_mb":1024,"disk_free_bytes":10000,"capacity":1,"runtime_healthy":true})).await.unwrap();
    let job=cluster.submit("owner:alice",None,&json!({"workload":"image","model_id":"approved-image","model_version":"1","input":{"prompt":"image"},"deadline_seconds":120})).await.unwrap();
    let assignment = cluster.reserve().await.unwrap().unwrap();
    let attempt = assignment["attempt_id"].as_str().unwrap();
    let job_id = job["id"].as_str().unwrap();
    let frame = |kind: &str, seq: i64, result: Value| {
        Frame::decode(&json!({"v":1,"type":kind,"session_id":session,"ts":chrono::Utc::now().to_rfc3339(),"job_id":job_id,"attempt_id":attempt,"lease_id":assignment["lease_id"],"seq":seq,"result":result}).to_string()).unwrap()
    };
    cluster
        .apply_frame("PC01", &frame("JOB_ACCEPT", 1, Value::Null))
        .await
        .unwrap();
    assert!(
        cluster
            .apply_frame(
                "PC01",
                &frame(
                    "JOB_COMPLETE",
                    2,
                    json!({"created":1,"data":[{"url":"https://media.invalid/unverified.png"}]})
                )
            )
            .await
            .is_err(),
        "arbitrary worker URLs must never complete a media job"
    );
    let mut tokens = frame("TOKEN_BATCH", 2, Value::Null);
    tokens.data["tokens"] = json!(["media bytes are forbidden"]);
    assert!(cluster.apply_frame("PC01", &tokens).await.is_err());
    let mut progress = frame("JOB_PROGRESS", 2, Value::Null);
    progress.data.as_object_mut().unwrap().remove("result");
    progress.data["stage"] = json!("running");
    progress.data["progress"] = json!(50);
    let mut invalid_progress = progress.clone();
    invalid_progress.data["preview"] = json!("media bytes are forbidden");
    assert!(
        cluster
            .apply_frame("PC01", &invalid_progress)
            .await
            .is_err()
    );
    invalid_progress = progress.clone();
    invalid_progress.data["progress"] = json!(101);
    assert!(
        cluster
            .apply_frame("PC01", &invalid_progress)
            .await
            .is_err()
    );
    assert!(cluster.apply_frame("PC01", &progress).await.unwrap());
    let fixture = StorageFixture::start().await;
    let storage = fixture.storage();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let app = router()
        .layer(Extension(cluster.clone()))
        .layer(Extension(storage.clone()))
        .with_state(state(db.clone(), config));
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let bytes = b"\x89PNG\r\n\x1a\nverified image bytes";
    let sha256 = crate::cluster::signing::sha256(bytes);
    let request = json!({"job_id":job_id,"attempt_id":attempt,"sha256":sha256,"bytes":bytes.len(),"resource_type":"image","format":"png","artifact_index":0});
    let authorize = |credential: &str, session_id: &str, input: &Value| {
        client
            .post(format!("{endpoint}/v1/worker/media-upload"))
            .bearer_auth(credential)
            .header("x-worker-id", "PC01")
            .header("x-worker-session", session_id)
            .json(input)
    };
    let connection = pool.acquire().await.unwrap();
    connection.client().execute("UPDATE users SET quota_policy_json=jsonb_build_object('daily_media_bytes',$1::bigint,'unrelated',true) WHERE id='owner:alice'",&[&(bytes.len() as i64)]).await.unwrap();
    drop(connection);
    assert!(
        !authorize("wrong", &session, &request)
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    assert!(
        !authorize(&token, "old-session", &request)
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    let mut wrong = request.clone();
    wrong["attempt_id"] = json!("wrong");
    assert!(
        !authorize(&token, &session, &wrong)
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    wrong = request.clone();
    wrong["format"] = json!("mp4");
    assert!(
        !authorize(&token, &session, &wrong)
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    let first = authorize(&token, &session, &request)
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert!(first["grant_id"].is_string(), "{first}");
    let second = authorize(&token, &session, &request)
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(first["grant_id"], second["grant_id"]);
    wrong = request.clone();
    wrong["sha256"] = json!("0".repeat(64));
    assert!(
        !authorize(&token, &session, &wrong)
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    wrong = request.clone();
    wrong["artifact_index"] = json!(1);
    assert!(
        !authorize(&token, &session, &wrong)
            .send()
            .await
            .unwrap()
            .status()
            .is_success(),
        "live reservation must consume quota"
    );
    let grant_id = first["grant_id"].as_str().unwrap();
    let connection = pool.acquire().await.unwrap();
    connection
        .client()
        .execute(
            "UPDATE media_upload_grants SET expires_at=now()-interval '1 second' WHERE id=$1",
            &[&grant_id],
        )
        .await
        .unwrap();
    connection.client().execute("UPDATE users SET quota_policy_json=jsonb_build_object('daily_media_bytes',0) WHERE id='owner:alice'",&[]).await.unwrap();
    drop(connection);
    assert!(
        !authorize(&token, &session, &request)
            .send()
            .await
            .unwrap()
            .status()
            .is_success(),
        "expired retry must reserve quota again"
    );
    let connection = pool.acquire().await.unwrap();
    connection.client().execute("UPDATE users SET quota_policy_json=jsonb_build_object('daily_media_bytes',$1::bigint) WHERE id='owner:alice'",&[&(bytes.len() as i64)]).await.unwrap();
    drop(connection);
    assert_eq!(
        authorize(&token, &session, &request)
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()["grant_id"],
        first["grant_id"]
    );
    let connection = pool.acquire().await.unwrap();
    connection.client().execute("UPDATE users SET quota_policy_json=jsonb_build_object('daily_media_bytes',$1::bigint) WHERE id='owner:alice'",&[&((bytes.len()*2) as i64)]).await.unwrap();
    drop(connection);
    let mut left = request.clone();
    left["artifact_index"] = json!(1);
    let mut right = request.clone();
    right["artifact_index"] = json!(2);
    let (left, right) = tokio::join!(
        authorize(&token, &session, &left).send(),
        authorize(&token, &session, &right).send()
    );
    assert_eq!(
        [left.unwrap(), right.unwrap()]
            .iter()
            .filter(|response| response.status().is_success())
            .count(),
        1,
        "parallel authorizations must not oversubscribe the remaining media reservation"
    );
    let receipt_url = format!("{endpoint}/v1/worker/media-upload/{grant_id}/receipt");
    let before_gets = fixture.state.gets.load(Ordering::SeqCst);
    assert!(
        !client
            .post(&receipt_url)
            .bearer_auth("wrong")
            .header("x-worker-id", "PC01")
            .header("x-worker-session", &session)
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    assert_eq!(
        before_gets,
        fixture.state.gets.load(Ordering::SeqCst),
        "credential must be checked before remote fetch"
    );
    let connection = pool.acquire().await.unwrap();
    connection
        .client()
        .execute(
            "UPDATE workers SET last_heartbeat_at=now()-interval '21 seconds' WHERE id='PC01'",
            &[],
        )
        .await
        .unwrap();
    drop(connection);
    assert!(
        !client
            .post(&receipt_url)
            .bearer_auth(&token)
            .header("x-worker-id", "PC01")
            .header("x-worker-session", &session)
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    assert_eq!(before_gets, fixture.state.gets.load(Ordering::SeqCst));
    let connection = pool.acquire().await.unwrap();
    connection
        .client()
        .execute(
            "UPDATE workers SET last_heartbeat_at=now() WHERE id='PC01'",
            &[],
        )
        .await
        .unwrap();
    drop(connection);
    fixture.state.fail_puts.store(1, Ordering::SeqCst);
    fixture.state.lose_receipts.store(1, Ordering::SeqCst);
    let output_dir = root.join("outputs").join(job_id).join(attempt);
    std::fs::create_dir_all(&output_dir).unwrap();
    let path = output_dir.join("0.png");
    std::fs::write(&path, bytes).unwrap();
    let mut worker_config =
        WorkerConfig::new("PC01", "wss://master.example/ws/v1/workers", root.clone()).unwrap();
    worker_config.control_url = endpoint.replacen("http://", "ws://", 1);
    fixture.state.fail_puts.store(3, Ordering::SeqCst);
    fixture.state.lose_receipts.store(0, Ordering::SeqCst);
    let saved = Artifact {
        path: path.clone(),
        format: "png".into(),
        bytes: bytes.len() as u64,
        sha256: sha256.clone(),
        index: 0,
    };
    assert!(
        upload_artifacts(
            &worker_config,
            "PC01",
            &session,
            &token,
            job_id,
            attempt,
            vec![saved]
        )
        .await
        .is_err()
    );
    assert!(
        path.exists(),
        "interrupted upload preserves its hashed local output"
    );
    fixture.state.fail_puts.store(1, Ordering::SeqCst);
    fixture.state.lose_receipts.store(1, Ordering::SeqCst);
    fixture.state.puts.store(0, Ordering::SeqCst);
    let result = upload_artifacts(
        &worker_config,
        "PC01",
        &session,
        &token,
        job_id,
        attempt,
        vec![Artifact {
            path: path.clone(),
            format: "png".into(),
            bytes: bytes.len() as u64,
            sha256,
            index: 0,
        }],
    )
    .await
    .unwrap();
    assert!(
        !path.exists(),
        "delete only after master verifies durable stored bytes"
    );
    assert_eq!(
        fixture.state.puts.load(Ordering::SeqCst),
        3,
        "retry handles precommit failure and ambiguous committed response via412"
    );
    let connection = pool.acquire().await.unwrap();
    assert_eq!(
        connection
            .client()
            .query_one("SELECT count(*) FROM media_assets", &[])
            .await
            .unwrap()
            .get::<_, i64>(0),
        0
    );
    drop(connection);
    let mut forged = result.clone();
    forged["media"][0]["grant_id"] = json!("forged");
    assert!(
        cluster
            .apply_frame("PC01", &frame("JOB_COMPLETE", 3, forged))
            .await
            .is_err()
    );
    let mut duplicate = result.clone();
    duplicate["media"]
        .as_array_mut()
        .unwrap()
        .push(result["media"][0].clone());
    assert!(
        cluster
            .apply_frame("PC01", &frame("JOB_COMPLETE", 3, duplicate))
            .await
            .is_err()
    );
    assert!(
        cluster
            .apply_frame("PC01", &frame("JOB_COMPLETE", 3, result.clone()))
            .await
            .unwrap()
    );
    assert!(
        cluster
            .apply_frame("PC01", &frame("JOB_COMPLETE", 3, result))
            .await
            .is_err()
    );
    let settled = cluster.job("owner:alice", job_id).await.unwrap();
    assert_eq!(settled["status"], "SUCCEEDED");
    let connection = pool.acquire().await.unwrap();
    let asset: String = connection
        .client()
        .query_one("SELECT id FROM media_assets WHERE job_id=$1", &[&job_id])
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        connection
            .client()
            .query_one("SELECT count(*) FROM media_assets", &[])
            .await
            .unwrap()
            .get::<_, i64>(0),
        1
    );
    drop(connection);
    assert!(
        !client
            .get(format!("{endpoint}/v1/media/{asset}"))
            .bearer_auth("sk-bob")
            .send()
            .await
            .unwrap()
            .status()
            .is_redirection()
    );
    let delivery = client
        .get(format!("{endpoint}/v1/media/{asset}"))
        .bearer_auth("sk-alice")
        .send()
        .await
        .unwrap();
    assert_eq!(delivery.status(), 307);
    assert_eq!(delivery.headers()["cache-control"], "no-store");
    let location = delivery.headers()["location"].to_str().unwrap();
    assert!(location.contains("X-Amz-Expires=120"));
    assert!(!location.contains("test-secret"));
    assert_eq!(
        client
            .get(location)
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .as_ref(),
        bytes
    );
    server.abort();
}
