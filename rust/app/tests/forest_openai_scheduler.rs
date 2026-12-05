use ninerouter::{
    cluster::{Cluster, protocol, schema},
    db_pg::{PgBackend, PgConfig},
};
use serde_json::{Value, json};
use std::{path::PathBuf, sync::Arc};

struct Fixture {
    root: PathBuf,
    backend: Arc<PgBackend>,
    cluster: Arc<Cluster>,
    endpoint: Value,
}

impl Fixture {
    async fn new() -> Option<Self> {
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            return None;
        };
        let root =
            std::env::temp_dir().join(format!("forest-endpoint-db-{}", protocol::identifier()));
        std::fs::create_dir_all(&root).unwrap();
        let backend =
            PgBackend::connect(PgConfig::new(&url, root.to_str(), false, Some(8)).unwrap())
                .unwrap();
        let cluster = Cluster::new(Some(backend.cluster_pool()));
        cluster.recover().await.unwrap();
        let endpoint = json!({"profile_sha256":"b".repeat(64),"upstream_model":"glm-family","response_models":["glm-family","@cf/zai-org/glm-5.3"],"capabilities":["chat","chat-stream"],"concurrency":1,"resource_class":"endpoint"});
        let fixture = Self {
            root,
            backend,
            cluster,
            endpoint,
        };
        let connection = fixture.backend.cluster_pool().acquire().await.unwrap();
        let manifest = json!({"model_id":"endpoint-text","version":"v1","runtime":"openai-compatible","endpoint_profile":fixture.endpoint});
        connection.client().execute("INSERT INTO model_versions(id,model_id,version,workload,runtime,manifest_json,manifest_sha256,signature_b64,min_vram_mb,min_disk_bytes,runtime_version) VALUES('endpoint','endpoint-text','v1','text','openai-compatible',$1::text::jsonb,'endpoint-hash','signature',0,0,'openai-compatible-v1')", &[&manifest.to_string()]).await.unwrap();
        connection.client().batch_execute("INSERT INTO model_versions(id,model_id,version,workload,runtime,manifest_json,manifest_sha256,signature_b64,min_vram_mb,min_disk_bytes,runtime_version) VALUES('gpu','gpu-text','v1','text','llama.cpp','{}','gpu-hash','signature',32,0,'gpu-v1')").await.unwrap();
        Some(fixture)
    }

    fn record(&self) -> Value {
        json!({"model_id":"endpoint-text","version":"v1","workload":"text","runtime":"openai-compatible","runtime_version":"openai-compatible-v1","manifest_sha256":"endpoint-hash","endpoint_profile":self.endpoint,"resource_class":"endpoint","capabilities":["chat","chat-stream"],"verified":true,"active":true,"is_loaded":true})
    }

    fn register(&self, record: Value, capacity: i64) -> Value {
        json!({"models":[record],"vram_total_mb":0,"vram_free_mb":0,"disk_free_bytes":1000000,"capacity":capacity,"runtime_healthy":true})
    }

    async fn close(self) {
        let pool = self.backend.cluster_pool();
        let connection = pool.acquire().await.unwrap();
        drop(self.cluster);
        drop(self.backend);
        connection
            .client()
            .batch_execute(&format!(
                "DROP SCHEMA \"{}\" CASCADE",
                pool.config().schema.as_ref().unwrap()
            ))
            .await
            .unwrap();
        std::fs::remove_dir_all(self.root).unwrap();
    }
}

#[tokio::test]
async fn endpoint_registration_binds_catalogue_digest_capabilities_and_single_slot() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    let token = fixture.cluster.enroll("api-node", "admin").await.unwrap();
    let auth = fixture
        .cluster
        .connect_worker("api-node", &token)
        .await
        .unwrap();
    for field in ["resource_class", "runtime", "endpoint_profile"] {
        let mut invalid = fixture.record();
        invalid[field] = json!("unapproved");
        assert!(
            fixture
                .cluster
                .register("api-node", &auth.session_id, &fixture.register(invalid, 1))
                .await
                .is_err(),
            "{field}"
        );
    }
    let mut changed = fixture.record();
    changed["endpoint_profile"]["profile_sha256"] = json!("c".repeat(64));
    assert!(
        fixture
            .cluster
            .register("api-node", &auth.session_id, &fixture.register(changed, 1))
            .await
            .is_err()
    );
    assert!(
        fixture
            .cluster
            .register(
                "api-node",
                &auth.session_id,
                &fixture.register(fixture.record(), 2)
            )
            .await
            .is_err()
    );
    fixture
        .cluster
        .register(
            "api-node",
            &auth.session_id,
            &fixture.register(fixture.record(), 1),
        )
        .await
        .unwrap();
    fixture
        .cluster
        .heartbeat(
            "api-node",
            &auth.session_id,
            &json!({"runtime_healthy":true,"loaded_models":[fixture.record()]}),
        )
        .await
        .unwrap();
    let inventory = fixture.cluster.workers(Some("api-node")).await.unwrap();
    assert_eq!(inventory[0]["vram_total_mb"], 0);
    assert_eq!(inventory[0]["inventory"][0]["resource_class"], "endpoint");
    assert_eq!(
        inventory[0]["inventory"][0]["endpoint_profile"],
        fixture.endpoint
    );
    fixture.close().await;
}

#[tokio::test]
async fn endpoint_capacity_reserves_zero_vram_without_admitting_gpu_work_or_a_second_attempt() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    let token = fixture.cluster.enroll("api-node", "admin").await.unwrap();
    let auth = fixture
        .cluster
        .connect_worker("api-node", &token)
        .await
        .unwrap();
    let mut registration = fixture.register(fixture.record(), 1);
    registration["models"].as_array_mut().unwrap().push(json!({"model_id":"gpu-text","version":"v1","manifest_sha256":"gpu-hash","runtime_version":"gpu-v1","verified":true}));
    fixture
        .cluster
        .register("api-node", &auth.session_id, &registration)
        .await
        .unwrap();
    fixture
        .cluster
        .heartbeat(
            "api-node",
            &auth.session_id,
            &json!({"runtime_healthy":true,"loaded_models":[fixture.record()]}),
        )
        .await
        .unwrap();
    for model in ["gpu-text", "endpoint-text", "endpoint-text"] {
        fixture.cluster.submit("owner", None, &json!({"workload":"text","model_id":model,"model_version":"v1","input":{"messages":[{"role":"user","content":"fixture"}]},"deadline_seconds":600})).await.unwrap();
    }
    let assignment = fixture.cluster.reserve().await.unwrap().unwrap();
    assert_eq!(assignment["model_id"], "endpoint-text");
    assert!(fixture.cluster.reserve().await.unwrap().is_none());
    let connection = fixture.backend.cluster_pool().acquire().await.unwrap();
    let lease = connection
        .client()
        .query_one(
            "SELECT vram_mb_reserved,resource_class FROM resource_leases WHERE attempt_id=$1",
            &[&assignment["attempt_id"].as_str().unwrap()],
        )
        .await
        .unwrap();
    assert_eq!(lease.get::<_, i64>(0), 0);
    assert_eq!(lease.get::<_, &str>(1), "endpoint");
    drop(connection);
    fixture.close().await;
}

#[tokio::test]
async fn endpoint_runtime_constraint_migration_preserves_legacy_catalogue_rows() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    let mut connection = fixture.backend.cluster_pool().acquire().await.unwrap();
    connection.client().batch_execute("DELETE FROM model_versions WHERE runtime='openai-compatible'; ALTER TABLE model_versions DROP CONSTRAINT model_versions_runtime_check; ALTER TABLE model_versions ADD CHECK(runtime IN ('llama.cpp','comfyui'))").await.unwrap();
    schema::migrate(connection.client_mut()).await.unwrap();
    let runtime: String = connection
        .client()
        .query_one(
            "SELECT runtime FROM model_versions WHERE model_id='gpu-text'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(runtime, "llama.cpp");
    connection.client().batch_execute("INSERT INTO model_versions(id,model_id,version,workload,runtime,manifest_json,manifest_sha256,signature_b64,min_vram_mb,min_disk_bytes,runtime_version) VALUES('new-endpoint','new-endpoint','v1','text','openai-compatible','{}','hash','signature',0,0,'openai-compatible-v1')").await.unwrap();
    drop(connection);
    fixture.close().await;
}

#[tokio::test]
async fn endpoint_admission_rejects_streaming_when_only_nonstream_chat_is_approved() {
    let Some(mut fixture) = Fixture::new().await else {
        return;
    };
    fixture.endpoint["capabilities"] = json!(["chat"]);
    let connection = fixture.backend.cluster_pool().acquire().await.unwrap();
    connection.client().execute("UPDATE model_versions SET manifest_json=jsonb_set(manifest_json,'{endpoint_profile}',$1::text::jsonb) WHERE model_id='endpoint-text'", &[&fixture.endpoint.to_string()]).await.unwrap();
    drop(connection);
    let request = |stream: bool| json!({"workload":"text","model_id":"endpoint-text","model_version":"v1","input":{"messages":[{"role":"user","content":"hello"}],"stream":stream},"deadline_seconds":600});
    assert!(
        fixture
            .cluster
            .submit("owner", None, &request(true))
            .await
            .is_err()
    );
    assert!(
        fixture
            .cluster
            .submit("owner", None, &request(false))
            .await
            .is_ok()
    );
    fixture.close().await;
}
