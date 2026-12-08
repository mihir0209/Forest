use ninerouter::{
    cluster::{Cluster, protocol::Frame},
    db_pg::{PgBackend, PgConfig},
};
use serde_json::{Value, json};

struct Fixture {
    root: std::path::PathBuf,
    backend: std::sync::Arc<PgBackend>,
    cluster: std::sync::Arc<Cluster>,
}

impl Fixture {
    async fn new() -> Option<Self> {
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            eprintln!("TEST_DATABASE_URL absent; scheduler integration skipped");
            return None;
        };
        let root = std::env::temp_dir().join(format!(
            "forest-ranking-{}",
            ninerouter::cluster::protocol::identifier()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let backend =
            PgBackend::connect(PgConfig::new(&url, root.to_str(), false, Some(8)).unwrap())
                .unwrap();
        let cluster = Cluster::new(Some(backend.cluster_pool()));
        cluster.recover().await.unwrap();
        let fixture = Self {
            root,
            backend,
            cluster,
        };
        fixture.sql("INSERT INTO model_versions(id,model_id,version,workload,runtime,manifest_json,manifest_sha256,signature_b64,min_vram_mb,min_disk_bytes,runtime_version) VALUES('text','exact','1','text','llama.cpp','{}','sha256','signature',100,10,'r1'),('image','image','1','image','comfyui','{}','sha256','signature',100,10,'r1')").await;
        Some(fixture)
    }

    async fn sql(&self, sql: &str) {
        self.backend
            .cluster_pool()
            .acquire()
            .await
            .unwrap()
            .client()
            .batch_execute(sql)
            .await
            .unwrap();
    }

    async fn worker(
        &self,
        id: &str,
        text_loaded: Option<bool>,
        image_loaded: Option<bool>,
        capacity: i64,
    ) {
        let token = self.cluster.enroll(id, "admin").await.unwrap();
        let auth = self.cluster.connect_worker(id, &token).await.unwrap();
        let models: Vec<_> = [("exact", text_loaded), ("image", image_loaded)].into_iter().filter_map(|(model, loaded)| loaded.map(|loaded| json!({"model_id":model,"version":"1","manifest_sha256":"sha256","runtime_version":"r1","verified":true,"is_loaded":loaded}))).collect();
        self.cluster.register(id, &auth.session_id, &json!({"models":models,"vram_total_mb":1024,"vram_free_mb":1024,"disk_free_bytes":10000,"capacity":capacity,"runtime_healthy":true})).await.unwrap();
        let loaded: Vec<_> = models
            .into_iter()
            .filter(|model| model["is_loaded"] == true)
            .collect();
        assert!(
            loaded.len() <= 1,
            "one runtime may publish only one loaded model"
        );
        self.cluster
            .heartbeat(
                id,
                &auth.session_id,
                &json!({"runtime_healthy":true,"loaded_models":loaded}),
            )
            .await
            .unwrap();
    }

    async fn submit(&self, workload: &str, budget: i64) -> Value {
        self.cluster.submit("owner", None, &json!({"workload":workload,"model_id":if workload=="text" {"exact"} else {"image"},"model_version":"1","input":{"prompt":"fixture","max_tokens":budget},"deadline_seconds":600})).await.unwrap()
    }

    async fn complete(&self, assignment: &Value, timing: Value) {
        for (kind, seq) in [("JOB_ACCEPT", 1), ("JOB_COMPLETE", 2)] {
            let mut frame = assignment.clone();
            frame["v"] = json!(1);
            frame["type"] = json!(kind);
            frame["seq"] = json!(seq);
            frame["ts"] = json!(chrono::Utc::now().to_rfc3339());
            frame["result"] = json!({"text":"done","usage":{"completion_tokens":timing["completion_tokens"].as_i64().unwrap_or(10)}});
            if !timing.is_null() && kind == "JOB_COMPLETE" {
                frame["timing"] = timing.clone();
            }
            self.cluster
                .apply_frame(
                    assignment["worker_id"].as_str().unwrap(),
                    &Frame::decode(&frame.to_string()).unwrap(),
                )
                .await
                .unwrap();
        }
    }

    async fn sample(&self, worker: &str, load: i64, inference: i64, tokens: i64) {
        let connection = self.backend.cluster_pool().acquire().await.unwrap();
        connection
            .client()
            .execute("UPDATE workers SET drained=(id<>$1)", &[&worker])
            .await
            .unwrap();
        self.submit("text", tokens).await;
        let assignment = self.cluster.reserve().await.unwrap().unwrap();
        assert_eq!(assignment["worker_id"], worker);
        self.complete(
            &assignment,
            json!({"load_ms":load,"inference_ms":inference,"completion_tokens":tokens}),
        )
        .await;
        self.sql("UPDATE workers SET drained=false").await;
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
async fn delayed_reservation_assignment_exposes_the_exact_durable_expiry() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    fixture.worker("PC01", Some(true), None, 1).await;
    fixture.submit("text", 100).await;
    let pool = fixture.backend.cluster_pool();
    let mut blocker = pool.acquire().await.unwrap();
    let blocker_pid: i32 = blocker
        .client()
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let transaction = blocker.client_mut().transaction().await.unwrap();
    transaction
        .query_one(
            "SELECT owner_id FROM cluster_master WHERE singleton FOR UPDATE",
            &[],
        )
        .await
        .unwrap();
    let cluster = fixture.cluster.clone();
    let reservation = tokio::spawn(async move { cluster.reserve().await });
    let observer = pool.acquire().await.unwrap();
    let blocked_at: String = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            if let Some(row) = observer.client().query_opt("SELECT to_char(xact_start AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)) AND query LIKE 'SELECT owner_id FROM cluster_master%'", &[&blocker_pid]).await.unwrap() {
                break row.get(0);
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }).await.expect("reservation must wait on the master ownership row lock");
    observer
        .client()
        .batch_execute("SELECT pg_sleep(0.2)")
        .await
        .unwrap();
    transaction.rollback().await.unwrap();
    let assignment = tokio::time::timeout(std::time::Duration::from_secs(3), reservation)
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .unwrap();
    let lease_id = assignment["lease_id"].as_str().unwrap();
    let durable_expiry: String = observer.client().query_one("SELECT to_char(expires_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') FROM resource_leases WHERE lease_id=$1", &[&lease_id]).await.unwrap().get(0);
    let durable_expiry = chrono::DateTime::parse_from_rfc3339(&durable_expiry).unwrap();
    let transaction_start = chrono::DateTime::parse_from_rfc3339(&blocked_at).unwrap();
    assert_eq!(
        durable_expiry - transaction_start,
        chrono::Duration::seconds(20)
    );
    let dispatched = ninerouter::cluster::protocol::envelope(
        "JOB_ASSIGN",
        assignment["session_id"].as_str().unwrap(),
        assignment.clone(),
    );
    let dispatched_at =
        chrono::DateTime::parse_from_rfc3339(dispatched["ts"].as_str().unwrap()).unwrap();
    assert!(
        dispatched_at + chrono::Duration::seconds(20) - durable_expiry
            >= chrono::Duration::milliseconds(200)
    );
    let advertised = assignment["lease_expires_at"]
        .as_str()
        .map(chrono::DateTime::parse_from_rfc3339)
        .transpose()
        .unwrap();
    assert_eq!(
        advertised,
        Some(durable_expiry),
        "dispatch must expose the inserted lease expiry, including time lost waiting for the database lock"
    );
    drop(observer);
    drop(blocker);
    fixture.close().await;
}

#[tokio::test]
async fn ranking_uses_actual_durable_throughput_but_loaded_and_eligibility_win() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    fixture.worker("PC01", Some(true), None, 1).await;
    fixture.worker("PC02", Some(true), None, 1).await;
    fixture.sample("PC01", 1000, 1000, 10).await;
    fixture.sample("PC02", 1000, 1000, 100).await;
    fixture.submit("text", 100).await;
    let assignment = fixture.cluster.reserve().await.unwrap().unwrap();
    assert_eq!(
        assignment["worker_id"], "PC02",
        "whole-inference throughput must break loaded ties"
    );
    fixture.complete(&assignment, Value::Null).await;
    fixture
        .sql("UPDATE worker_models SET is_loaded=false WHERE worker_id='PC02'")
        .await;
    fixture.submit("text", 100).await;
    let assignment = fixture.cluster.reserve().await.unwrap().unwrap();
    assert_eq!(
        assignment["worker_id"], "PC01",
        "loaded exact model precedes predicted cost"
    );
    fixture.complete(&assignment, Value::Null).await;
    fixture.sql("UPDATE worker_models SET is_loaded=true; UPDATE workers SET disk_free_bytes=0 WHERE id='PC02'").await;
    fixture.submit("text", 100).await;
    assert_eq!(
        fixture.cluster.reserve().await.unwrap().unwrap()["worker_id"],
        "PC01"
    );
    fixture.close().await;
}

#[tokio::test]
async fn ranking_combines_cold_load_and_requested_output_cost() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    fixture.worker("PC01", Some(false), None, 1).await;
    fixture.worker("PC02", Some(false), None, 1).await;
    fixture.sample("PC01", 5000, 1000, 100).await;
    fixture.sample("PC02", 1000, 2000, 100).await;
    fixture.submit("text", 100).await;
    let assignment = fixture.cluster.reserve().await.unwrap().unwrap();
    assert_eq!(
        assignment["worker_id"], "PC02",
        "short output favors shorter measured load"
    );
    fixture.complete(&assignment, Value::Null).await;
    fixture.submit("text", 1000).await;
    assert_eq!(
        fixture.cluster.reserve().await.unwrap().unwrap()["worker_id"],
        "PC01",
        "long output favors measured throughput despite slower load"
    );
    fixture.close().await;
}

#[tokio::test]
async fn media_preserves_the_only_ready_text_worker_even_if_its_media_is_loaded() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    fixture.worker("PC01", Some(false), Some(true), 1).await;
    fixture.worker("PC02", None, Some(false), 1).await;
    fixture.submit("image", 100).await;
    assert_eq!(
        fixture.cluster.reserve().await.unwrap().unwrap()["worker_id"],
        "PC02",
        "an eligible media alternative protects the last ready text worker"
    );
    fixture.submit("text", 100).await;
    assert_eq!(
        fixture.cluster.reserve().await.unwrap().unwrap()["worker_id"],
        "PC01"
    );
    fixture.close().await;
}

#[tokio::test]
async fn ranking_fallback_is_deterministic_and_locked_slots_cannot_be_reused() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    fixture.worker("PC01", Some(true), None, 1).await;
    fixture.worker("PC02", Some(true), None, 1).await;
    fixture.submit("text", 100).await;
    let mut connection = fixture.backend.cluster_pool().acquire().await.unwrap();
    let transaction = connection.client_mut().transaction().await.unwrap();
    transaction
        .query_one("SELECT id FROM workers WHERE id='PC01' FOR UPDATE", &[])
        .await
        .unwrap();
    assert_eq!(
        fixture.cluster.reserve().await.unwrap().unwrap()["worker_id"],
        "PC02",
        "locked first choice must be skipped"
    );
    transaction.rollback().await.unwrap();
    fixture.submit("text", 100).await;
    fixture.submit("text", 100).await;
    let (left, right) = tokio::join!(fixture.cluster.reserve(), fixture.cluster.reserve());
    let assignments: Vec<_> = [left.unwrap(), right.unwrap()]
        .into_iter()
        .flatten()
        .collect();
    assert_eq!(assignments.len(), 1);
    assert_eq!(assignments[0]["worker_id"], "PC01");
    let connection = fixture.backend.cluster_pool().acquire().await.unwrap();
    let rows = connection.client().query("SELECT worker_id,sum(slots_reserved) FROM resource_leases WHERE released_at IS NULL AND expires_at>now() GROUP BY worker_id", &[]).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| row.get::<_, i64>(1) == 1));
    fixture.close().await;
}

#[tokio::test]
async fn ranking_ignores_stale_and_older_than_32_durable_completions() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    fixture.worker("PC01", Some(true), None, 1).await;
    fixture.worker("PC02", Some(true), None, 1).await;
    fixture.sample("PC01", 1000, 2000, 100).await;
    fixture.sample("PC02", 1000, 1, 32_768).await;
    fixture.sql("UPDATE job_events e SET created_at=now()-interval '8 days' FROM job_attempts a WHERE e.attempt_id=a.attempt_id AND a.worker_id='PC02' AND e.event_type='complete'").await;
    fixture.submit("text", 100).await;
    let assignment = fixture.cluster.reserve().await.unwrap().unwrap();
    assert_eq!(
        assignment["worker_id"], "PC01",
        "stale timing cannot beat an available current measurement"
    );
    fixture.complete(&assignment, Value::Null).await;
    fixture.sql("UPDATE job_events e SET created_at=now() FROM job_attempts a WHERE e.attempt_id=a.attempt_id AND a.worker_id='PC02' AND e.event_type='complete'").await;
    for _ in 0..32 {
        fixture.sample("PC02", 1000, 10000, 100).await;
    }
    fixture.submit("text", 100).await;
    assert_eq!(
        fixture.cluster.reserve().await.unwrap().unwrap()["worker_id"],
        "PC01",
        "the obsolete large-output sample must be outside the latest32 window"
    );
    fixture.close().await;
}

#[tokio::test]
async fn ranking_does_not_borrow_other_version_or_zero_duration_throughput() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    fixture.worker("PC01", Some(true), None, 1).await;
    fixture.worker("PC02", Some(true), None, 1).await;
    fixture.sample("PC02", 0, 0, 100).await;
    fixture.submit("text", 100).await;
    let assignment = fixture.cluster.reserve().await.unwrap().unwrap();
    assert_eq!(
        assignment["worker_id"], "PC01",
        "zero-duration rate is unavailable, so ID breaks the fallback tie"
    );
    fixture.complete(&assignment, Value::Null).await;
    fixture.sample("PC02", 1000, 100, 100).await;
    fixture.sql("INSERT INTO model_versions SELECT 'text2',model_id,'2',workload,runtime,manifest_json,manifest_sha256,signature_b64,min_vram_mb,min_disk_bytes,runtime_version,deprecated,created_at FROM model_versions WHERE id='text'; UPDATE jobs SET model_version='2' WHERE id IN (SELECT job_id FROM job_attempts WHERE worker_id='PC02')").await;
    fixture.submit("text", 100).await;
    assert_eq!(
        fixture.cluster.reserve().await.unwrap().unwrap()["worker_id"],
        "PC01",
        "another version's success must not become this version's measured rate"
    );
    fixture.close().await;
}

#[tokio::test]
async fn ranking_accounts_for_active_slot_contention_and_keeps_job_priority() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    fixture.worker("PC01", Some(true), None, 2).await;
    fixture.worker("PC02", Some(true), None, 2).await;
    let first = fixture.submit("text", 100).await;
    assert_eq!(
        fixture.cluster.reserve().await.unwrap().unwrap()["job_id"],
        first["id"]
    );
    let older = fixture.submit("text", 100).await;
    let urgent = fixture.submit("text", 100).await;
    let connection = fixture.backend.cluster_pool().acquire().await.unwrap();
    connection
        .client()
        .execute(
            "UPDATE jobs SET priority=100 WHERE id=$1",
            &[&urgent["id"].as_str().unwrap()],
        )
        .await
        .unwrap();
    let assignment = fixture.cluster.reserve().await.unwrap().unwrap();
    assert_eq!(
        assignment["job_id"], urgent["id"],
        "worker ranking must retain priority/age ordering"
    );
    assert_eq!(
        assignment["worker_id"], "PC02",
        "an empty worker beats an equally measured occupied worker"
    );
    assert_eq!(
        fixture
            .cluster
            .job("owner", older["id"].as_str().unwrap())
            .await
            .unwrap()["status"],
        "QUEUED"
    );
    fixture.close().await;
}

#[tokio::test]
async fn media_may_use_last_text_capacity_when_no_other_worker_is_eligible() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    fixture.worker("PC01", Some(false), Some(true), 1).await;
    fixture.worker("PC02", None, Some(false), 1).await;
    fixture
        .sql("UPDATE workers SET disk_free_bytes=0 WHERE id='PC02'")
        .await;
    fixture.submit("image", 100).await;
    assert_eq!(
        fixture.cluster.reserve().await.unwrap().unwrap()["worker_id"],
        "PC01",
        "text conservation must not bypass media eligibility or cause starvation without an eligible alternative"
    );
    fixture.close().await;
}
