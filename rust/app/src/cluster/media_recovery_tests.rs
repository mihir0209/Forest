use super::*;
use crate::cluster::media_storage::fixture::StorageFixture;
use crate::cluster::protocol::Frame;
use crate::{config::Config, db::Database};
use std::sync::atomic::Ordering;

#[tokio::test]
async fn master_restart_fences_interrupted_media_receipt_and_retains_lease_until_expiry() {
    let Ok(database_url) = std::env::var("TEST_DATABASE_URL") else {
        eprintln!("TEST_DATABASE_URL absent; media recovery integration skipped");
        return;
    };
    let root =
        std::env::temp_dir().join(format!("forest-media-recovery-{}", protocol::identifier()));
    let config = Config {
        data_dir: root.clone(),
        ..Default::default()
    };
    let db = Database::open_postgres(&config, &database_url).unwrap();
    let pool = db.pg_backend().unwrap().cluster_pool();
    let cluster = Cluster::new(Some(pool.clone()));
    cluster.recover().await.unwrap();
    let connection = pool.acquire().await.unwrap();
    connection.client().batch_execute("INSERT INTO model_versions(id,model_id,version,workload,runtime,manifest_json,manifest_sha256,signature_b64,min_vram_mb,min_disk_bytes,runtime_version) VALUES('image-model','approved-image','1','image','comfyui','{}','signed-digest','signature',100,10,'pinned-runtime')").await.unwrap();
    let enrollment = cluster.enroll("PC01", "admin").await.unwrap();
    let auth = cluster.connect_worker("PC01", &enrollment).await.unwrap();
    let token = auth.reconnect_token.unwrap();
    let registration = json!({"models":[{"model_id":"approved-image","version":"1","manifest_sha256":"signed-digest","runtime_version":"pinned-runtime","verified":true}],"vram_total_mb":1024,"vram_free_mb":1024,"disk_free_bytes":10000,"capacity":1,"runtime_healthy":true});
    cluster
        .register("PC01", &auth.session_id, &registration)
        .await
        .unwrap();
    let job = cluster.submit("owner:recovery", None, &json!({"workload":"image","model_id":"approved-image","model_version":"1","input":{"prompt":"image"},"deadline_seconds":120})).await.unwrap();
    let assignment = cluster.reserve().await.unwrap().unwrap();
    let job_id = job["id"].as_str().unwrap();
    let attempt = assignment["attempt_id"].as_str().unwrap();
    let frame = |kind: &str, seq: i64, result: Value| {
        Frame::decode(&json!({"v":1,"type":kind,"session_id":auth.session_id,"ts":chrono::Utc::now().to_rfc3339(),"job_id":job_id,"attempt_id":attempt,"lease_id":assignment["lease_id"],"seq":seq,"result":result}).to_string()).unwrap()
    };
    cluster
        .apply_frame("PC01", &frame("JOB_ACCEPT", 1, Value::Null))
        .await
        .unwrap();
    let fixture = StorageFixture::start().await;
    let storage = fixture.storage();
    let bytes = b"\x89PNG\r\n\x1a\ninterrupted media";
    let request = || UploadRequest {
        job_id: job_id.into(),
        attempt_id: attempt.into(),
        sha256: crate::cluster::signing::sha256(bytes),
        bytes: bytes.len() as u64,
        resource_type: "image".into(),
        format: "png".into(),
        artifact_index: 0,
    };
    let (grant, target) = cluster
        .create_media_grant(&storage, "PC01", &auth.session_id, &token, request())
        .await
        .unwrap();
    let grant_id = grant["id"].as_str().unwrap();
    let mut upload = reqwest::Client::new().put(&target.url);
    for (name, value) in target.headers {
        upload = upload.header(name, value);
    }
    upload
        .body(bytes.to_vec())
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let gets_before = fixture.state.gets.load(Ordering::SeqCst);
    let started = std::time::Instant::now();
    drop(cluster);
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
    assert!(
        recovered
            .verify_media_grant(&storage, "PC01", &auth.session_id, &token, grant_id)
            .await
            .is_err()
    );
    assert_eq!(
        fixture.state.gets.load(Ordering::SeqCst),
        gets_before,
        "fenced receipt must fail before fetching stored bytes"
    );
    assert!(
        recovered
            .apply_frame(
                "PC01",
                &frame("JOB_COMPLETE", 2, json!({"media":[{"grant_id":grant_id}]}))
            )
            .await
            .is_err()
    );
    assert!(recovered.reserve().await.unwrap().is_none());
    let held: bool = connection.client().query_one("SELECT released_at IS NULL AND expires_at>now() FROM resource_leases WHERE attempt_id=$1", &[&attempt]).await.unwrap().get(0);
    assert!(
        held,
        "master replacement cannot release a live execution lease"
    );
    let next = recovered.connect_worker("PC01", &token).await.unwrap();
    recovered
        .register("PC01", &next.session_id, &registration)
        .await
        .unwrap();
    assert!(recovered.reserve().await.unwrap().is_none());
    assert!(
        recovered
            .verify_media_grant(&storage, "PC01", &next.session_id, &token, grant_id)
            .await
            .is_err()
    );
    connection
        .client()
        .execute(
            "UPDATE resource_leases SET expires_at=now()-interval '1 second' WHERE attempt_id=$1",
            &[&attempt],
        )
        .await
        .unwrap();
    recovered.tick().await.unwrap();
    assert!(
        recovered.reserve().await.unwrap().is_none(),
        "expiry invalidates runtime health"
    );
    recovered
        .heartbeat("PC01", &next.session_id, &json!({"runtime_healthy":true}))
        .await
        .unwrap();
    let retried = recovered.reserve().await.unwrap().unwrap();
    assert_eq!(retried["job_id"], job_id);
    assert_ne!(retried["attempt_id"], attempt);
    assert_ne!(retried["lease_id"], assignment["lease_id"]);
    assert!(
        recovered
            .verify_media_grant(&storage, "PC01", &next.session_id, &token, grant_id)
            .await
            .is_err()
    );
    let row = connection.client().query_one("SELECT (SELECT status FROM job_attempts WHERE attempt_id=$1),(SELECT count(*) FROM media_assets)", &[&attempt]).await.unwrap();
    assert_eq!(row.get::<_, &str>(0), "INTERRUPTED");
    assert_eq!(row.get::<_, i64>(1), 0);
    assert_eq!(fixture.state.gets.load(Ordering::SeqCst), gets_before);
    println!(
        "MASTER_MEDIA_RECOVERY recovery_and_expiry_fixture_ms={} assets=0 stale_receipts_rejected=true fresh_attempt=true",
        started.elapsed().as_millis()
    );
    let schema = connection
        .client()
        .query_one("SELECT current_schema()", &[])
        .await
        .unwrap()
        .get::<_, String>(0);
    drop(recovered);
    connection
        .client()
        .batch_execute(&format!("DROP SCHEMA \"{schema}\" CASCADE"))
        .await
        .unwrap();
    drop(connection);
    drop(db);
    if root.exists() {
        std::fs::remove_dir_all(root).unwrap();
    }
}
