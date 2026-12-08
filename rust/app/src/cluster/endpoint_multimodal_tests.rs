use super::{Cluster, api, gateway, media_storage::fixture::StorageFixture, protocol};
use crate::{
    config::Config,
    db::{ApiKey, Database},
    worker::{config::WorkerConfig, endpoint_config::EndpointProfile, secrets},
};
use axum::{
    Json, Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    middleware,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::Engine;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

const WAV: &[u8] = b"RIFF\x18\0\0\0WAVEfmt \x10\0\0\0verified audio bytes";
const PNG: &[u8] = b"\x89PNG\r\n\x1a\nverified image bytes";
const VIDEO: &[u8] = b"\0\0\0\x18ftypmp42verified video bytes";

async fn upstream(
    State(origin): State<String>,
    Path(operation): Path<String>,
    headers: HeaderMap,
    body: Option<Json<Value>>,
) -> Response {
    if operation == "artifact" || operation == "redirect" {
        assert!(
            !headers.contains_key("authorization"),
            "Endpoint bearer must never reach artifacts"
        );
        if operation == "redirect" {
            return (StatusCode::FOUND, [("location", "/v1/artifact")]).into_response();
        }
        return ([("content-type", "video/mp4")], VIDEO).into_response();
    }
    assert_eq!(
        headers.get("authorization").unwrap(),
        "Bearer local-fixture-endpoint-key"
    );
    if operation == "models" {
        return Json(json!({"data":[{"id":"fixture-upstream"}]})).into_response();
    }
    if operation == "videos/video_1" {
        return Json(json!({"id":"video_1","status":"completed","data":[{"url":format!("{origin}/v1/artifact")}]})).into_response();
    }
    let input = body.unwrap().0;
    assert_eq!(input["model"], "fixture-upstream");
    match operation.as_str() {
        "embeddings" => Json(json!({"object":"list","model":if input["input"] == "bad-identity" { "substituted" } else { "fixture-response" },"data":[{"object":"embedding","index":0,"embedding":[0.25,0.75]}],"usage":{"prompt_tokens":1,"total_tokens":1}})).into_response(),
        "images/generations" => {
            let mut value = json!({"created":1,"data":[{"b64_json":base64::engine::general_purpose::STANDARD.encode(PNG)}]});
            match input["prompt"].as_str().unwrap_or_default() {
                "bad-identity" => value["model"] = json!("substituted"),
                "ssrf" => value["data"] = json!([{"url":"http://169.254.169.254/latest/meta-data"}]),
                "redirect" => value["data"] = json!([{"url":format!("{origin}/v1/redirect")}]),
                "malformed" => value["data"] = json!([{"b64_json":"bm90LWltYWdl"}]),
                "provider-error" => return (StatusCode::BAD_REQUEST, Json(json!({"error":{"message":"secret upstream details","code":"bad_request"}}))).into_response(),
                _ => (),
            }
            Json(value).into_response()
        },
        "videos/generations" => Json(json!({"id":"video_1","status":"queued"})).into_response(),
        "audio/speech" => ([("content-type","audio/wav")], WAV).into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn bounded_get(client: &reqwest::Client, url: &str, key: &str) -> reqwest::Response {
    client.get(url).bearer_auth(key).send().await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn endpoint_multimodal_real_master_pg_native_worker_and_scoped_http_artifacts() {
    let Ok(database_url) = std::env::var("TEST_DATABASE_URL") else {
        eprintln!("TEST_DATABASE_URL absent; multimodal native integration skipped");
        return;
    };
    let _ = tracing_subscriber::fmt()
        .with_env_filter("ninerouter=debug")
        .try_init();
    let root = std::env::temp_dir().join(format!("forest-multimodal-{}", protocol::identifier()));
    std::fs::create_dir_all(&root).unwrap();
    let config = Arc::new(Config {
        data_dir: root.join("master"),
        ..Default::default()
    });
    let db = Database::open_postgres(&config, &database_url).unwrap();
    for (id, key, owner) in [
        ("alice", "sk-mm-alice", "alice"),
        ("bob", "sk-mm-bob", "bob"),
    ] {
        db.save_api_key(&ApiKey {
            id: id.into(),
            key: key.into(),
            owner_ref: Some(owner.into()),
            ..Default::default()
        })
        .unwrap();
    }
    let pool = db.pg_backend().unwrap().cluster_pool();
    let cluster = Cluster::new(Some(pool.clone()));
    cluster.start();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !cluster.is_ready() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let upstream_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", upstream_listener.local_addr().unwrap());
    let upstream_app = Router::new()
        .route("/v1/{*operation}", get(upstream).post(upstream))
        .with_state(origin.clone());
    let upstream_server =
        tokio::spawn(async move { axum::serve(upstream_listener, upstream_app).await.unwrap() });
    let profile: EndpointProfile = serde_json::from_value(json!({"model_id":"endpoint-mm","version":"v1","workload":"embedding","upstream_model":"fixture-upstream","response_models":["fixture-upstream","fixture-response"],"artifact_origins":[origin],"base_url":format!("{origin}/v1"),"credential_file":"config/endpoint.key","capabilities":["embedding","image-generation","video-generation","audio-speech"],"concurrency":1,"resource_class":"endpoint","manifest_sha256":"a".repeat(64)})).unwrap();
    profile.validate().unwrap();
    let manifest = json!({"model_id":"endpoint-mm","version":"v1","workload":"embedding","runtime":"openai-compatible","runtime_version":"openai-compatible-v1","min_vram_mb":0,"min_disk_bytes":0,"files":[],"endpoint_profile":profile.metadata().unwrap()});
    serde_json::from_value::<super::signing::Manifest>(manifest.clone())
        .unwrap()
        .validate()
        .unwrap();
    let connection = pool.acquire().await.unwrap();
    connection.client().execute("INSERT INTO model_versions(id,model_id,version,workload,runtime,manifest_json,manifest_sha256,signature_b64,min_vram_mb,min_disk_bytes,runtime_version) VALUES('endpoint-mm','endpoint-mm','v1','embedding','openai-compatible',$1::text::jsonb,$2,'fixture-signature',0,0,'openai-compatible-v1')",&[&manifest.to_string(),&"a".repeat(64)]).await.unwrap();
    drop(connection);
    let token = cluster.enroll("native-mm", "admin").await.unwrap();
    let storage = StorageFixture::start().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let state = super::media::integration_tests::state(db.clone(), config);
    let app = Router::new()
        .route("/v1/embeddings", post(|| async { StatusCode::NOT_FOUND }))
        .route(
            "/v1/images/generations",
            post(|| async { StatusCode::NOT_FOUND }),
        )
        .route(
            "/v1/videos/generations",
            post(|| async { StatusCode::NOT_FOUND }),
        )
        .route("/v1/audio/speech", post(|| async { StatusCode::NOT_FOUND }))
        .route("/v1/videos/{id}", get(|| async { StatusCode::NOT_FOUND }))
        .merge(api::router(state.clone(), cluster.clone()))
        .layer(middleware::from_fn_with_state(state, gateway::bridge))
        .layer(axum::Extension(cluster.clone()))
        .layer(axum::Extension(storage.storage()));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let mut worker = WorkerConfig::new(
        "native-mm",
        "wss://master.example/ws/v1/workers",
        root.join("worker"),
    )
    .unwrap();
    worker.openai_compatible = vec![profile];
    worker.create_layout().unwrap();
    secrets::store_token(
        &worker.root.join("config/endpoint.key"),
        b"local-fixture-endpoint-key",
    )
    .unwrap();
    secrets::store_token(&worker.root.join("config/worker.token"), token.as_bytes()).unwrap();
    // Worker transport is explicit test-only IP loopback; production configuration remains WSS.
    worker.control_url = format!("wss://{}/ws/v1/workers", listener_address(&base));
    let control = format!("{}/ws/v1/workers", base.replacen("http://", "ws://", 1));
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let worker_task = tokio::spawn(async move {
        crate::worker::connection::run_loopback_test(worker, &control, stopped).await
    });
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(18))
        .build()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let workers = cluster.workers(Some("native-mm")).await.unwrap();
            if workers
                .first()
                .is_some_and(|worker| worker["runtime_healthy"] == true)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap();
    let submit = |path: &str, body: Value| {
        client
            .post(format!("{base}{path}"))
            .bearer_auth("sk-mm-alice")
            .json(&body)
            .send()
    };
    let response = submit(
        "/v1/embeddings",
        json!({"model":"cluster/endpoint-mm@v1","input":"tree","dimensions":2}),
    )
    .await
    .unwrap();
    let status = response.status();
    let embedding: Value = response.json().await.unwrap();
    assert_eq!(status, 200, "{embedding}");
    assert_eq!(embedding["model"], "cluster/endpoint-mm@v1");
    assert_eq!(embedding["data"][0]["embedding"], json!([0.25, 0.75]));
    // Check capability rejection happens before a job is created.
    let before: i64 = pool
        .acquire()
        .await
        .unwrap()
        .client()
        .query_one("SELECT count(*) FROM jobs", &[])
        .await
        .unwrap()
        .get(0);
    let mismatch=cluster.submit("owner:alice",None,&json!({"model_id":"endpoint-mm","model_version":"v1","workload":"text","input":{"messages":[{"role":"user","content":"no chat capability"}]}})).await;
    assert!(mismatch.is_err());
    let after: i64 = pool
        .acquire()
        .await
        .unwrap()
        .client()
        .query_one("SELECT count(*) FROM jobs", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(before, after);
    let response = submit(
        "/v1/images/generations",
        json!({"model":"cluster/endpoint-mm@v1","prompt":"lake"}),
    )
    .await
    .unwrap();
    assert_eq!(response.status(), 200);
    let image: Value = response.json().await.unwrap();
    let image_url = image["data"][0]["url"].as_str().unwrap();
    let denied = bounded_get(&client, &format!("{base}{image_url}"), "sk-mm-bob").await;
    assert!(!denied.status().is_success() && !denied.status().is_redirection());
    let delivery = bounded_get(&client, &format!("{base}{image_url}"), "sk-mm-alice").await;
    assert_eq!(delivery.status(), 307);
    let image_location = delivery.headers()["location"].to_str().unwrap();
    assert_eq!(
        client
            .get(image_location)
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .as_ref(),
        PNG
    );
    let response = submit(
        "/v1/videos/generations",
        json!({"model":"cluster/endpoint-mm@v1","prompt":"forest"}),
    )
    .await
    .unwrap();
    assert_eq!(response.status(), 202);
    let video: Value = response.json().await.unwrap();
    let video_url = format!("{base}/v1/videos/{}", video["id"].as_str().unwrap());
    assert_eq!(
        bounded_get(&client, &video_url, "sk-mm-bob").await.status(),
        404
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let response = bounded_get(&client, &video_url, "sk-mm-alice").await;
            assert_eq!(response.status(), 200);
            let video: Value = response.json().await.unwrap();
            if video["status"] == "completed" {
                break;
            }
            assert_ne!(video["status"], "failed", "{video}");
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap();
    let speech = submit(
        "/v1/audio/speech",
        json!({"model":"cluster/endpoint-mm@v1","input":"tree","response_format":"wav"}),
    )
    .await
    .unwrap();
    assert_eq!(speech.status(), 200);
    assert_eq!(speech.headers()["content-type"], "audio/wav");
    assert_eq!(speech.bytes().await.unwrap().as_ref(), WAV);
    for prompt in [
        "bad-identity",
        "ssrf",
        "redirect",
        "malformed",
        "provider-error",
    ] {
        let response = submit(
            "/v1/images/generations",
            json!({"model":"cluster/endpoint-mm@v1","prompt":prompt}),
        )
        .await
        .unwrap();
        assert!(!response.status().is_success(), "{prompt}");
        let error = response.text().await.unwrap();
        assert!(!error.contains("secret upstream details"));
    }
    let connection = pool.acquire().await.unwrap();
    let rows=connection.client().query("SELECT j.workload,j.max_attempts,count(a.attempt_id),COALESCE(max(l.vram_mb_reserved),0) FROM jobs j JOIN job_attempts a ON a.job_id=j.id JOIN resource_leases l USING(attempt_id) GROUP BY j.id",&[]).await.unwrap();
    assert!(rows.len() >= 9);
    for row in rows {
        if row.get::<_, &str>(0) != "embedding" {
            assert_eq!(row.get::<_, i32>(1), 1);
        }
        assert_eq!(row.get::<_, i64>(2), 1);
        assert_eq!(row.get::<_, i64>(3), 0);
    }
    assert_eq!(
        storage
            .state
            .puts
            .load(std::sync::atomic::Ordering::Relaxed),
        3
    );
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(5), worker_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    drop(denied);
    drop(delivery);
    drop(client);
    server.abort();
    let _ = server.await;
    upstream_server.abort();
    let _ = upstream_server.await;
    drop(connection);
    let weak = Arc::downgrade(&cluster);
    drop(cluster);
    drop(db);
    tokio::time::timeout(Duration::from_secs(5), async {
        while weak.strong_count() > 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("Master and connection tasks must stop before fixture schema removal");
    let cleanup = pool.acquire().await.unwrap();
    cleanup
        .client()
        .batch_execute(&format!(
            "DROP SCHEMA \"{}\" CASCADE",
            pool.config().schema.as_ref().unwrap()
        ))
        .await
        .unwrap();
    std::fs::remove_dir_all(root).unwrap();
}
fn listener_address(base: &str) -> &str {
    base.strip_prefix("http://").unwrap()
}
