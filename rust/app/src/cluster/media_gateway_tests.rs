use super::super::media_storage::fixture::StorageFixture;
use crate::{
    config::Config,
    db::{ApiKey, Database},
    worker::{
        comfyui::{Artifact, upload_artifacts},
        config::WorkerConfig,
    },
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{sync::Arc, sync::atomic::Ordering, time::Duration};

async fn post(
    client: &reqwest::Client,
    base: &str,
    path: &str,
    key: &str,
    body: Value,
) -> reqwest::Response {
    client
        .post(format!("{base}{path}"))
        .bearer_auth(key)
        .json(&body)
        .send()
        .await
        .unwrap()
}

async fn completed_video(client: &reqwest::Client, base: &str, key: &str, handle: &Value) -> Value {
    let id = handle["id"].as_str().unwrap();
    assert!(id.starts_with("forest-"));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let response = client
                .get(format!("{base}/v1/videos/{id}"))
                .bearer_auth(key)
                .send()
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                200,
                "video polling must preserve the submitting endpoint policy"
            );
            let video: Value = response.json().await.unwrap();
            if video["status"] == "completed" {
                return video["result"].clone();
            }
            assert_ne!(video["status"], "failed", "{video}");
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_router_media_routes_require_uploaded_verified_receipts_and_owner_delivery() {
    let Ok(database_url) = std::env::var("TEST_DATABASE_URL") else {
        return;
    };
    let root = std::env::temp_dir().join(format!(
        "forest-media-gateway-{}",
        super::protocol::identifier()
    ));
    std::fs::create_dir_all(&root).unwrap();
    let config = Arc::new(Config {
        data_dir: root.clone(),
        ..Default::default()
    });
    let db = Database::open_postgres(&config, &database_url).unwrap();
    for (id, key, owner) in [
        ("gateway", "sk-gateway", "alice"),
        ("other-owner", "sk-other-owner", "bob"),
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
    let admin_id = "media-fixture-admin";
    let admin_hash = bcrypt::hash("media-fixture-secure-bootstrap", bcrypt::DEFAULT_COST).unwrap();
    pool.execute(
        "INSERT INTO users(id,email,password_hash)VALUES($1,'media-fixture-admin@example.test',$2)"
            .into(),
        vec![admin_id.into(), admin_hash.into()],
    )
    .unwrap();
    pool.execute(
        "INSERT INTO user_roles(user_id,role_id)VALUES($1,'admin')".into(),
        vec![admin_id.into()],
    )
    .unwrap();
    let connection = pool.acquire().await.unwrap();
    for (model, workload) in [("picture", "image"), ("movie", "video")] {
        connection.client().execute("INSERT INTO model_versions(id,model_id,version,workload,runtime,manifest_json,manifest_sha256,signature_b64,min_vram_mb,min_disk_bytes,runtime_version) VALUES($1,$1,'1',$2,'comfyui','{\"execution_vram_mb\":64}','sha256','signature',100,10,'r1')", &[&model,&workload]).await.unwrap();
    }
    drop(connection);
    let storage = StorageFixture::start().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let app =
        crate::routes::create_router(super::integration_tests::state(db.clone(), config.clone()))
            .layer(axum::Extension(storage.storage()));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(12))
        .build()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if client
                .get(format!("{base}/ready"))
                .send()
                .await
                .unwrap()
                .status()
                == 200
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let login:Value=client.post(format!("{base}/api/cluster/auth/login")).json(&json!({"email":"media-fixture-admin@example.test","password":"media-fixture-secure-bootstrap"})).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    let enrollment: Value = client
        .post(format!("{base}/v1/admin/workers/enroll"))
        .bearer_auth(login["token"].as_str().unwrap())
        .json(&json!({"worker_id":"PC01"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let endpoint = format!("{}/ws/v1/workers", base.replacen("http://", "ws://", 1));
    let (mut socket, _) = tokio_tungstenite::connect_async(endpoint).await.unwrap();
    socket.send(tokio_tungstenite::tungstenite::Message::Text(json!({"v":1,"type":"AUTH","session_id":"","ts":chrono::Utc::now().to_rfc3339(),"worker_id":"PC01","token":enrollment["enrollment_token"]}).to_string().into())).await.unwrap();
    let auth: Value =
        serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(auth["type"], "AUTH_OK");
    let session = auth["session_id"].as_str().unwrap().to_owned();
    let token = auth["reconnect_token"].as_str().unwrap().to_owned();
    socket.send(tokio_tungstenite::tungstenite::Message::Text(json!({"v":1,"type":"REGISTER","session_id":session,"ts":chrono::Utc::now().to_rfc3339(),"models":[{"model_id":"picture","version":"1","manifest_sha256":"sha256","runtime_version":"r1","verified":true,"is_loaded":false},{"model_id":"movie","version":"1","manifest_sha256":"sha256","runtime_version":"r1","verified":true,"is_loaded":false}],"vram_total_mb":32768,"vram_free_mb":32768,"disk_free_bytes":10000,"capacity":1,"runtime_healthy":true}).to_string().into())).await.unwrap();
    let reconcile: Value =
        serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(reconcile["type"], "RECONCILE");
    let worker_root = root.clone();
    let worker_base = base.clone();
    let worker = tokio::spawn(async move {
        let mut worker_config =
            WorkerConfig::new("PC01", "wss://master.example/ws/v1/workers", worker_root).unwrap();
        worker_config.control_url = worker_base.replacen("http://", "ws://", 1);
        let mut heartbeat = tokio::time::interval(Duration::from_secs(5));
        loop {
            let mut frame = tokio::select! {
                _ = heartbeat.tick() => json!({"type":"HEARTBEAT","vram_free_mb":32768,"disk_free_bytes":10000,"runtime_healthy":true,"loaded_models":[]}),
                message = socket.next() => {
                    let Some(Ok(message)) = message else { break };
                    if message.is_close() { break; }
                    let Ok(assignment) = serde_json::from_str::<Value>(message.to_text().unwrap()) else { continue };
                    if assignment["type"] != "JOB_ASSIGN" { continue; }
                    let mut accepted = assignment.clone();
                    accepted["type"] = json!("JOB_ACCEPT");
                    accepted["session_id"] = json!(session);
                    accepted["ts"] = json!(chrono::Utc::now().to_rfc3339());
                    accepted["seq"] = json!(1);
                    socket.send(tokio_tungstenite::tungstenite::Message::Text(accepted.to_string().into())).await.unwrap();
                    let job = assignment["job_id"].as_str().unwrap();
                    let attempt = assignment["attempt_id"].as_str().unwrap();
                    let (format, bytes) = if assignment["model_id"] == "picture" {
                        ("png", b"\x89PNG\r\n\x1a\nverified gateway image".as_slice())
                    } else {
                        assert_eq!(assignment["model_id"], "movie");
                        ("mp4", b"\0\0\0\x18ftypmp42verified gateway video".as_slice())
                    };
                    let path = worker_config.root.join("outputs").join(job).join(attempt).join(format!("0.{format}"));
                    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                    std::fs::write(&path, bytes).unwrap();
                    let result = upload_artifacts(&worker_config, "PC01", &session, &token, job, attempt, vec![Artifact {
                        path: path.clone(),
                        format: format.into(),
                        bytes: bytes.len() as u64,
                        sha256: crate::cluster::signing::sha256(bytes),
                        index: 0,
                    }]).await.unwrap();
                    assert!(!path.exists(), "verified durable receipt must precede local deletion");
                    let mut complete = assignment;
                    complete["type"] = json!("JOB_COMPLETE");
                    complete["seq"] = json!(2);
                    complete["result"] = result;
                    complete
                }
            };
            frame["v"] = json!(1);
            frame["session_id"] = json!(session);
            frame["ts"] = json!(chrono::Utc::now().to_rfc3339());
            if socket
                .send(tokio_tungstenite::tungstenite::Message::Text(
                    frame.to_string().into(),
                ))
                .await
                .is_err()
            {
                break;
            }
        }
    });
    let image = post(
        &client,
        &base,
        "/v1/images/generations",
        "sk-gateway",
        json!({"model":"cluster/picture@1","prompt":"lake"}),
    )
    .await;
    assert_eq!(image.status(), 200);
    let image: Value = image.json().await.unwrap();
    let mut outputs = vec![(image, "image", "png")];
    for path in [
        "/v1/images/generations?response_format=binary",
        "/api/v1/images/generations?response_format=raw",
    ] {
        assert_eq!(
            post(
                &client,
                &base,
                path,
                "sk-gateway",
                json!({"model":"cluster/picture@1","prompt":"lake"})
            )
            .await
            .status(),
            400
        );
    }
    for (endpoint, model) in [
        ("/v1/images/generations", "cluster/picture@1"),
        ("/v1/videos/generations", "cluster/movie@1"),
    ] {
        assert_eq!(
            post(
                &client,
                &base,
                endpoint,
                "sk-gateway",
                json!({"model":model,"prompt":"lake","stream":true})
            )
            .await
            .status(),
            400
        );
    }
    for endpoint in [
        "/v1/videos/generations",
        "/v1/videos/edits",
        "/v1/videos/extensions",
    ] {
        let key = if endpoint.ends_with("generations") {
            "sk-gateway".to_owned()
        } else {
            assert_eq!(
                post(
                    &client,
                    &base,
                    endpoint,
                    "sk-gateway",
                    json!({"model":"cluster/movie@1"})
                )
                .await
                .status(),
                400
            );
            let key = format!("sk-{}", endpoint.rsplit('/').next().unwrap());
            db.save_api_key(&ApiKey {
                id: key.clone(),
                key: key.clone(),
                owner_ref: Some("alice".into()),
                allowed_models: "cluster/movie@1".into(),
                allowed_endpoints: endpoint.into(),
                ..Default::default()
            })
            .unwrap();
            key
        };
        let response = post(
            &client,
            &base,
            endpoint,
            &key,
            json!({"model":"cluster/movie@1","prompt":"waves"}),
        )
        .await;
        assert_eq!(response.status(), 202);
        let handle: Value = response.json().await.unwrap();
        assert_eq!(
            client
                .get(format!(
                    "{base}/v1/videos/{}",
                    handle["id"].as_str().unwrap()
                ))
                .bearer_auth("sk-other-owner")
                .send()
                .await
                .unwrap()
                .status(),
            404
        );
        outputs.push((
            completed_video(&client, &base, &key, &handle).await,
            "video",
            "mp4",
        ));
    }
    for (result, workload, format) in &outputs {
        assert!(result["created"].as_i64().unwrap() > 0);
        assert_eq!(result["data"].as_array().unwrap().len(), 1);
        let asset = result["data"][0]["url"]
            .as_str()
            .unwrap()
            .strip_prefix("/v1/media/")
            .expect("compatibility payload must reference the owner-authorized delivery route");
        assert!(!asset.is_empty() && !asset.contains('/'));
        assert!(result["data"][0]["b64_json"].is_null());
        if *workload == "video" {
            assert_eq!(result["media_assets"].as_array().unwrap().len(), 1);
            assert_eq!(result["media_assets"][0]["id"], asset);
            assert_eq!(result["media_assets"][0]["resource_type"], *workload);
            assert_eq!(result["media_assets"][0]["format"], *format);
        }
        let delivery = client
            .get(format!("{base}/v1/media/{asset}"))
            .bearer_auth("sk-gateway")
            .send()
            .await
            .unwrap();
        assert_eq!(delivery.status(), 307);
        assert_eq!(delivery.headers()["cache-control"], "no-store");
        let url = delivery.headers()["location"].to_str().unwrap();
        assert_eq!(
            url::Url::parse(url)
                .unwrap()
                .query_pairs()
                .find(|(key, _)| key == "X-Amz-Expires")
                .unwrap()
                .1,
            "120"
        );
        let stored = client
            .get(url)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let connection = pool.acquire().await.unwrap();
        let row = connection.client().query_one("SELECT a.user_id,a.resource_type,a.format,g.sha256,a.bytes,g.state,j.status FROM media_assets a JOIN media_upload_grants g ON g.asset_id=a.id JOIN jobs j ON j.id=a.job_id WHERE a.id=$1", &[&asset]).await.unwrap();
        assert_eq!(row.get::<_, &str>(0), "owner:alice");
        assert_eq!(row.get::<_, &str>(1), *workload);
        assert_eq!(row.get::<_, &str>(2), *format);
        assert_eq!(
            row.get::<_, &str>(3),
            crate::cluster::signing::sha256(&stored)
        );
        assert_eq!(row.get::<_, i64>(4), stored.len() as i64);
        assert_eq!(row.get::<_, &str>(5), "settled");
        assert_eq!(row.get::<_, &str>(6), "SUCCEEDED");
        let foreign = client
            .get(format!("{base}/v1/media/{asset}"))
            .bearer_auth("sk-other-owner")
            .send()
            .await
            .unwrap();
        assert!(!foreign.status().is_success() && foreign.status() != 307);
        assert!(!foreign.text().await.unwrap().contains("X-Amz-Signature"));
    }
    assert_eq!(storage.state.puts.load(Ordering::SeqCst), 4);
    assert_eq!(
        storage.state.gets.load(Ordering::SeqCst),
        8,
        "each object must be independently verified before delivery"
    );
    let connection = pool.acquire().await.unwrap();
    assert_eq!(
        connection
            .client()
            .query_one("SELECT count(*) FROM media_assets", &[])
            .await
            .unwrap()
            .get::<_, i64>(0),
        4
    );
    drop(connection);
    worker.abort();
    let _ = worker.await;
    server.abort();
    let _ = server.await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let connection = pool.acquire().await.unwrap();
    connection
        .client()
        .batch_execute(&format!(
            "DROP SCHEMA \"{}\" CASCADE",
            db.pg_schema().unwrap()
        ))
        .await
        .unwrap();
    std::fs::remove_dir_all(root).unwrap();
}
