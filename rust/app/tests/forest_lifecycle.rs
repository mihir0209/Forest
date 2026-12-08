use base64::{Engine, engine::general_purpose::STANDARD};
use ninerouter::{
    cluster::{
        Cluster,
        deployments::{DeploymentRequest, LifecycleActor},
        protocol::{self, Frame},
        signing::{
            self, Action, Manifest, ModelFile, Operation, SignedManifest, SignedOperation,
            SigningService,
        },
    },
    db_pg::{PgBackend, PgConfig},
};
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn keys() -> (String, Ed25519KeyPair) {
    let document = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    (
        STANDARD.encode(document.as_ref()),
        Ed25519KeyPair::from_pkcs8(document.as_ref()).unwrap(),
    )
}

fn manifest(key: &Ed25519KeyPair) -> SignedManifest {
    let manifest = Manifest {
        model_id: "tree".into(),
        version: "v1".into(),
        workload: "text".into(),
        runtime: "llama.cpp".into(),
        runtime_version: "approved-1".into(),
        min_vram_mb: 28672,
        min_disk_bytes: 4,
        execution_vram_mb: Some(json!(2048)),
        endpoint_profile: None,
        files: vec![ModelFile {
            path: "weights.gguf".into(),
            bytes: 4,
            sha256: signing::sha256(b"GGUF"),
            source_id: "tree-v1".into(),
        }],
    };
    SignedManifest {
        signature_b64: STANDARD.encode(key.sign(&signing::canonical(&manifest).unwrap()).as_ref()),
        manifest,
    }
}

fn control(worker: &str, action: Action) -> Operation {
    let now = chrono::Utc::now().timestamp();
    Operation {
        operation_id: protocol::identifier(),
        target_worker_id: worker.into(),
        action,
        manifest_sha256: String::new(),
        issued_at: now,
        expires_at: now + 600,
        nonce: protocol::identifier(),
        model_id: None,
        version: None,
        manifest: None,
        sources: BTreeMap::new(),
        command: None,
        transfer: None,
    }
}

#[test]
fn canonical_signatures_bind_all_profile_and_operation_fields() {
    let (private, key) = keys();
    assert_eq!(
        signing::canonical(&json!({"z":{"b":2,"a":1},"a":[{"d":4,"c":3}]})).unwrap(),
        br#"{"a":[{"c":3,"d":4}],"z":{"a":1,"b":2}}"#
    );
    let service = SigningService::new(Some(private.as_str()), None, vec![]).unwrap();
    let signed = manifest(&key);
    signed.verify(&service.public_key).unwrap();
    let mut changed = signed.clone();
    changed.manifest.execution_vram_mb = Some(json!(0));
    assert!(changed.verify(&service.public_key).is_err());
    for value in [
        Value::Null,
        json!(-1),
        json!(1.5),
        json!(1048577),
        json!("1"),
        json!(true),
    ] {
        let mut raw = serde_json::to_value(&signed.manifest).unwrap();
        raw["execution_vram_mb"] = value;
        let invalid: Manifest = serde_json::from_value(raw).unwrap();
        assert!(invalid.validate().is_err());
    }
    for value in [0, 1, 1048576] {
        let mut valid = signed.manifest.clone();
        valid.execution_vram_mb = Some(json!(value));
        valid.validate().unwrap();
    }
    let operation = service.sign(control("PC01", Action::GetStatus)).unwrap();
    operation
        .verify(&service.public_key, "PC01", chrono::Utc::now().timestamp())
        .unwrap();
    let original = serde_json::to_value(&operation).unwrap();
    for field in [
        "operation_id",
        "target_worker_id",
        "action",
        "manifest_sha256",
        "issued_at",
        "expires_at",
        "nonce",
        "model_id",
        "version",
        "sources",
    ] {
        let mut changed = original.clone();
        changed["operation"][field] = match field {
            "issued_at" | "expires_at" => json!(0),
            "sources" => json!({"evil":{"url":"https://evil.test/x","expires_at":0}}),
            _ => json!("modified"),
        };
        assert!(
            serde_json::from_value::<SignedOperation>(changed)
                .map(|operation| operation
                    .verify(&service.public_key, "PC01", chrono::Utc::now().timestamp())
                    .is_err())
                .unwrap_or(true),
            "{field} must be authenticated"
        );
    }
    for (target, issued, expires) in [("PC02", 0, 100), ("PC01", 100, 200), ("PC01", -200, -100)] {
        let now = chrono::Utc::now().timestamp();
        let mut invalid = control(target, Action::GetStatus);
        invalid.issued_at = now + issued;
        invalid.expires_at = now + expires;
        let forged = SignedOperation {
            signature_b64: STANDARD
                .encode(key.sign(&signing::canonical(&invalid).unwrap()).as_ref()),
            operation: invalid,
        };
        assert!(forged.verify(&service.public_key, "PC01", now).is_err());
    }
    let (_, other) = keys();
    assert!(signed.verify(other.public_key().as_ref()).is_err());
    let public = STANDARD.encode(key.public_key().as_ref());
    let offline = SigningService::new(None, Some(&public), vec![]).unwrap();
    offline.validate(&operation).unwrap();
    assert!(offline.sign(control("PC01", Action::Drain)).is_err());
}

#[test]
fn manifest_rejects_traversal_collision_archives_and_unapproved_profiles() {
    let (_, key) = keys();
    for path in [
        "../x.gguf",
        "/x.gguf",
        "C:/x.gguf",
        "\\\\host\\x.gguf",
        "a\\..\\x.gguf",
        "a//x.gguf",
        "a/./x.gguf",
        "a/%2e%2e/x.gguf",
        "NUL.gguf",
        "a./x.gguf",
        "a:stream.gguf",
        "x.exe",
        "x.py",
        "x.pkl",
        "x.pt",
        "x.zip",
        "x.tar",
        "forest.manifest.json",
    ] {
        let mut signed = manifest(&key);
        signed.manifest.files[0].path = path.into();
        assert!(signed.manifest.validate().is_err(), "{path}");
    }
    let mut signed = manifest(&key);
    let mut second = signed.manifest.files[0].clone();
    second.path = "WEIGHTS.GGUF".into();
    signed.manifest.files.push(second);
    signed.manifest.min_disk_bytes = 8;
    assert!(signed.manifest.validate().is_err());
    let mut signed = manifest(&key);
    let mut second = signed.manifest.files[0].clone();
    second.path = "weights.gguf/child.gguf".into();
    signed.manifest.files.push(second);
    signed.manifest.min_disk_bytes = 8;
    assert!(signed.manifest.validate().is_err());
    let mut signed = manifest(&key);
    signed.manifest.runtime = "arbitrary".into();
    assert!(signed.manifest.validate().is_err());
    assert!(
        signing::approved_url(
            "https://approved.test.evil/x",
            &["https://approved.test/".into()]
        )
        .is_err()
    );
    assert!(
        signing::approved_url(
            "https://approved.test/private-other/x",
            &["https://approved.test/private/".into()]
        )
        .is_err()
    );
    assert!(
        signing::approved_url(
            "http://approved.test/private/x",
            &["https://approved.test/private/".into()]
        )
        .is_err()
    );
    assert!(
        signing::approved_url(
            "https://approved.test/private/x?secret=capability",
            &["https://approved.test/private/".into()]
        )
        .is_ok()
    );
}

async fn setup() -> Option<(
    std::path::PathBuf,
    PgConfig,
    std::sync::Arc<PgBackend>,
    std::sync::Arc<Cluster>,
    String,
)> {
    let url = std::env::var("TEST_DATABASE_URL").ok()?;
    let root = std::env::temp_dir().join(format!("forest-lifecycle-{}", protocol::identifier()));
    std::fs::create_dir_all(&root).unwrap();
    let config = PgConfig::new(&url, root.to_str(), false, Some(8)).unwrap();
    let backend = PgBackend::connect(config.clone()).unwrap();
    backend.cluster_pool().execute("WITH inserted AS (INSERT INTO users(id) VALUES('admin:token') ON CONFLICT DO NOTHING) INSERT INTO user_roles(user_id,role_id) VALUES('admin:token','admin') ON CONFLICT DO NOTHING".into(),vec![]).unwrap();
    let (private, _) = keys();
    let cluster = Cluster::with_signing(
        backend.cluster_pool(),
        SigningService::new(Some(&private), None, vec![]).unwrap(),
    );
    cluster.recover().await.unwrap();
    Some((root, config, backend, cluster, private))
}

async fn connect(cluster: &Cluster, worker: &str) -> (String, String) {
    let token = cluster.enroll(worker, "admin:token").await.unwrap();
    let auth = cluster.connect_worker(worker, &token).await.unwrap();
    cluster.register(worker,&auth.session_id,&json!({"models":[],"vram_total_mb":32768,"vram_free_mb":32768,"disk_free_bytes":1000000000,"capacity":1,"runtime_healthy":false})).await.unwrap();
    (auth.session_id, auth.reconnect_token.unwrap())
}

fn request(workers: &[&str], action: &str) -> DeploymentRequest {
    serde_json::from_value(json!({"action":action,"workers":workers})).unwrap()
}

fn result(frame: &Value, sequence: i64, success: bool) -> Frame {
    Frame::decode(&protocol::envelope("OP_RESULT",frame["session_id"].as_str().unwrap(),json!({"operation_id":frame["operation_id"],"seq":sequence,"stage":"complete","success":success})).to_string()).unwrap()
}

#[tokio::test]
async fn durable_canary_batches_offline_pending_reconnect_replay_and_failure_pause() {
    let Some((root, config, backend, cluster, private)) = setup().await else {
        return;
    };
    let (_, token1) = connect(&cluster, "PC01").await;
    connect(&cluster, "PC02").await;
    connect(&cluster, "PC03").await;
    cluster.enroll("PC04", "admin:token").await.unwrap();
    let deployment = cluster
        .create_deployment(
            &LifecycleActor::authenticated_admin("admin:token").unwrap(),
            request(&["PC01", "PC02", "PC03", "PC04"], "GET_STATUS"),
        )
        .await
        .unwrap();
    assert_eq!(deployment["batch_size"], 2);
    let id = deployment["id"].as_str().unwrap();
    let frames = cluster.reconcile_deployments().await.unwrap();
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0]["worker_id"], "PC01");
    assert!(cluster.reconcile_deployments().await.unwrap().is_empty());
    let signer = SigningService::new(Some(&private), None, vec![]).unwrap();
    let signed: SignedOperation = serde_json::from_value(frames[0]["signed"].clone()).unwrap();
    signer.validate(&signed).unwrap();
    let mut gap = result(&frames[0], 2, true);
    assert!(cluster.apply_operation_frame("PC01", &gap).await.is_err());
    let new_auth = cluster.connect_worker("PC01", &token1).await.unwrap();
    cluster.register("PC01",&new_auth.session_id,&json!({"models":[],"vram_total_mb":32768,"vram_free_mb":32768,"disk_free_bytes":1000000000,"capacity":1})).await.unwrap();
    let resumed = cluster.reconcile_deployments().await.unwrap();
    assert_eq!(resumed.len(), 1);
    assert_eq!(resumed[0]["operation_id"], frames[0]["operation_id"]);
    assert!(
        cluster
            .apply_operation_frame("PC01", &result(&frames[0], 1, true))
            .await
            .is_err()
    );
    assert!(
        cluster
            .apply_operation_frame("PC01", &result(&resumed[0], 1, true))
            .await
            .unwrap()
    );
    assert!(
        !cluster
            .apply_operation_frame("PC01", &result(&resumed[0], 1, true))
            .await
            .unwrap()
    );
    let frames = cluster.reconcile_deployments().await.unwrap();
    assert_eq!(frames.len(), 2);
    assert!(frames.iter().all(|frame| frame["worker_id"] != "PC04"));
    assert_eq!(cluster.deployment(id).await.unwrap()["status"], "RUNNING");
    gap = result(&frames[0], 1, false);
    gap.data["reason"] = json!("https://repo.test/file?secret=must-not-persist");
    cluster
        .apply_operation_frame(frames[0]["worker_id"].as_str().unwrap(), &gap)
        .await
        .unwrap();
    cluster.reconcile_deployments().await.unwrap();
    assert_eq!(cluster.deployment(id).await.unwrap()["status"], "PAUSED");
    cluster
        .apply_operation_frame(
            frames[1]["worker_id"].as_str().unwrap(),
            &result(&frames[1], 1, true),
        )
        .await
        .unwrap();
    let data = cluster.deployment(id).await.unwrap();
    let offline = data["targets"]
        .as_array()
        .unwrap()
        .iter()
        .find(|target| target["worker_id"] == "PC04")
        .unwrap();
    assert_eq!(offline["status"], "PENDING");
    assert!(!data.to_string().contains("must-not-persist"));
    let connection = backend.cluster_pool().acquire().await.unwrap();
    let events: String = connection
        .client()
        .query_one(
            "SELECT coalesce(json_agg(payload_json)::text,'[]') FROM operation_events",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(!events.contains("must-not-persist"));
    let plain = LifecycleActor::authenticated_admin("admin:token").unwrap();
    assert!(
        cluster
            .confirm_deployment_control(&plain, id, "cancel")
            .await
            .is_err()
    );
    assert!(
        cluster
            .control_deployment(&plain, id, "cancel", "nonce")
            .await
            .is_err()
    );
    drop(cluster);
    connection
        .client()
        .batch_execute(&format!(
            "DROP SCHEMA \"{}\" CASCADE",
            config.schema.unwrap()
        ))
        .await
        .unwrap();
    drop(connection);
    drop(backend);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn successful_canary_rollout_advances_in_bounded_batches_and_survives_master_recovery() {
    let Some((root, config, backend, cluster, private)) = setup().await else {
        return;
    };
    let (_, reconnect_token) = connect(&cluster, "PC01").await;
    let (_, reconnect_token2) = connect(&cluster, "PC02").await;
    let (_, reconnect_token3) = connect(&cluster, "PC03").await;
    let deployment = cluster
        .create_deployment(
            &LifecycleActor::authenticated_admin("admin:token").unwrap(),
            request(&["PC01", "PC02", "PC03"], "GET_STATUS"),
        )
        .await
        .unwrap();
    let id = deployment["id"].as_str().unwrap().to_owned();
    let first = cluster.reconcile_deployments().await.unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0]["worker_id"], "PC01");
    drop(cluster);
    let recovered = Cluster::with_signing(
        backend.cluster_pool(),
        SigningService::new(Some(&private), None, vec![]).unwrap(),
    );
    recovered.recover().await.unwrap();
    assert_eq!(recovered.deployment(&id).await.unwrap()["status"], "CANARY");
    let reconnected = recovered
        .connect_worker("PC01", &reconnect_token)
        .await
        .unwrap();
    recovered.register("PC01",&reconnected.session_id,&json!({"models":[],"vram_total_mb":32768,"vram_free_mb":32768,"disk_free_bytes":1000000000,"capacity":1})).await.unwrap();
    for (worker, token) in [("PC02", reconnect_token2), ("PC03", reconnect_token3)] {
        let auth = recovered.connect_worker(worker, &token).await.unwrap();
        recovered.register(worker,&auth.session_id,&json!({"models":[],"vram_total_mb":32768,"vram_free_mb":32768,"disk_free_bytes":1000000000,"capacity":1})).await.unwrap();
    }
    let resent = recovered.reconcile_deployments().await.unwrap();
    assert_eq!(resent.len(), 1);
    assert_eq!(resent[0]["operation_id"], first[0]["operation_id"]);
    assert_ne!(resent[0]["session_id"], first[0]["session_id"]);
    assert!(
        recovered
            .apply_operation_frame("PC01", &result(&resent[0], 1, true))
            .await
            .unwrap()
    );
    let batch = recovered.reconcile_deployments().await.unwrap();
    assert_eq!(batch.len(), 2);
    assert!(batch.iter().all(|frame| frame["worker_id"] != "PC01"));
    for frame in &batch {
        assert!(
            recovered
                .apply_operation_frame(
                    frame["worker_id"].as_str().unwrap(),
                    &result(frame, 1, true)
                )
                .await
                .unwrap()
        );
    }
    assert!(recovered.reconcile_deployments().await.unwrap().is_empty());
    let completed = recovered.deployment(&id).await.unwrap();
    assert_eq!(completed["status"], "SUCCEEDED");
    assert_eq!(
        completed["targets"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|target| target["status"] == "SUCCEEDED")
            .count(),
        3
    );
    assert!(!completed.to_string().contains("envelope_json"));
    assert_eq!(
        recovered
            .deployments()
            .await
            .unwrap()
            .iter()
            .find(|row| row["id"] == id)
            .unwrap()["status"],
        "SUCCEEDED"
    );
    drop(recovered);
    let connection = backend.cluster_pool().acquire().await.unwrap();
    connection
        .client()
        .batch_execute(&format!(
            "DROP SCHEMA \"{}\" CASCADE",
            config.schema.unwrap()
        ))
        .await
        .unwrap();
    drop(connection);
    drop(backend);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn signed_registration_confirmation_binding_offline_signer_and_no_unsigned_state() {
    let Some((root, config, backend, cluster, private)) = setup().await else {
        return;
    };
    connect(&cluster, "PC01").await;
    let key = Ed25519KeyPair::from_pkcs8(&STANDARD.decode(&private).unwrap()).unwrap();
    let signed = manifest(&key);
    let mut forged = signed.clone();
    forged.manifest.min_vram_mb = 0;
    assert!(
        cluster
            .register_manifest("admin:token", forged)
            .await
            .is_err()
    );
    cluster
        .register_manifest("admin:token", signed.clone())
        .await
        .unwrap();
    cluster
        .register_manifest("admin:token", signed)
        .await
        .unwrap();
    assert_eq!(cluster.manifests().await.unwrap().len(), 1);
    for principal in ["admin:token", "admin:dashboard"] {
        let actor = LifecycleActor::authenticated_admin(principal).unwrap();
        for action in ["DRAIN", "DELETE_MODEL", "RESTART_AGENT"] {
            let mut desired = request(&["PC01"], action);
            desired.confirmation = Some("forged-assurance".into());
            assert!(cluster.confirm_deployment(&actor, &desired).await.is_err());
            assert!(cluster.create_deployment(&actor, desired).await.is_err());
        }
    }
    drop(cluster);
    let public = STANDARD.encode(key.public_key().as_ref());
    let offline = Cluster::with_signing(
        backend.cluster_pool(),
        SigningService::new(None, Some(&public), vec![]).unwrap(),
    );
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            if offline.recover().await.is_ok() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        offline
            .create_deployment(
                &LifecycleActor::authenticated_admin("admin:token").unwrap(),
                request(&["PC01"], "GET_STATUS")
            )
            .await
            .is_err()
    );
    let mut desired = request(&["PC01"], "GET_STATUS");
    desired.pre_signed = vec![
        SigningService::new(Some(&private), None, vec![])
            .unwrap()
            .sign(control("PC01", Action::GetStatus))
            .unwrap(),
    ];
    let deployed = offline
        .create_deployment(
            &LifecycleActor::authenticated_admin("admin:token").unwrap(),
            desired,
        )
        .await
        .unwrap();
    assert_eq!(deployed["targets"].as_array().unwrap().len(), 1);
    let connection = backend.cluster_pool().acquire().await.unwrap();
    let count: i64 = connection
        .client()
        .query_one("SELECT count(*) FROM deployments", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(count, 1);
    drop(offline);
    connection
        .client()
        .batch_execute(&format!(
            "DROP SCHEMA \"{}\" CASCADE",
            config.schema.unwrap()
        ))
        .await
        .unwrap();
    drop(connection);
    drop(backend);
    std::fs::remove_dir_all(root).unwrap();
}

fn state(
    db: std::sync::Arc<ninerouter::db::Database>,
    config: std::sync::Arc<ninerouter::config::Config>,
) -> ninerouter::routes::AppState {
    let tracker = ninerouter::combo_router::ComboTracker::new();
    ninerouter::routes::AppState {
        db,
        config: config.clone(),
        proxy: std::sync::Arc::new(ninerouter::proxy::ProxyService::new()),
        original: ninerouter::original::Original::empty(),
        combo_tracker: tracker.clone(),
        token_cache: ninerouter::cache::TokenCache::default(),
        circuit_breaker: tracker.circuit_breakers.clone(),
        console_buffer: ninerouter::routes::ConsoleLogBuffer::new(),
        rate_limiter: std::sync::Arc::new(ninerouter::ratelimit::RateLimiter::from_config(&config)),
    }
}

#[tokio::test]
async fn plain_token_and_dashboard_session_cannot_confirm_or_execute_destructive_http_actions() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;
    let config = std::sync::Arc::new(ninerouter::config::Config::default());
    let db = ninerouter::db::Database::open_in_memory().unwrap();
    let cluster = Cluster::new(None);
    let router = ninerouter::cluster::api::router(state(db, config.clone()), cluster);
    let jwt = ninerouter::auth::create_dashboard_jwt(&config.jwt_secret);
    let previous_token = std::env::var_os("ADMIN_API_TOKEN");
    unsafe {
        std::env::set_var("ADMIN_API_TOKEN", "lifecycle-test-admin");
    }
    for (header, value) in [
        ("authorization", "Bearer lifecycle-test-admin".to_owned()),
        ("cookie", format!("auth_token={jwt}")),
    ] {
        for (path, body) in [
            (
                "/v1/admin/operations/confirm",
                json!({"action":"RESTART_AGENT","workers":["PC01"]}),
            ),
            (
                "/v1/admin/deployments",
                json!({"action":"RESTART_AGENT","workers":["PC01"],"confirmation":"nonce"}),
            ),
            (
                "/v1/admin/deployments",
                json!({"action":"DELETE_MODEL","model_id":"pine","version":"v1","workers":["PC01"],"confirmation":"nonce"}),
            ),
            (
                "/v1/admin/workers/PC01/operations",
                json!({"action":"RESTART_AGENT","confirmation":"nonce"}),
            ),
            ("/v1/admin/deployments/example/cancel/confirm", json!({})),
            ("/v1/admin/deployments/example/resume/confirm", json!({})),
            (
                "/v1/admin/deployments/example/cancel",
                json!({"confirmation":"nonce"}),
            ),
            (
                "/v1/admin/deployments/example/resume",
                json!({"confirmation":"nonce"}),
            ),
        ] {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(path)
                        .header(header, value.clone())
                        .header("host", "localhost")
                        .header("origin", "http://localhost")
                        .header("content-type", "application/json")
                        .body(Body::from(body.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                axum::http::StatusCode::FORBIDDEN,
                "{header} {path}"
            );
            let bytes = axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap();
            assert!(
                std::str::from_utf8(&bytes)
                    .unwrap()
                    .contains("MFA assurance required"),
                "{header} {path} must reach MFA gate"
            );
        }
    }
    unsafe {
        match previous_token {
            Some(value) => std::env::set_var("ADMIN_API_TOKEN", value),
            None => std::env::remove_var("ADMIN_API_TOKEN"),
        };
    }
}
