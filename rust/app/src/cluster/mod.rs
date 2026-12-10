pub mod alerts;
pub mod api;
mod dashboard;
pub mod deployments;
pub(crate) mod diagnostics;
pub(crate) mod embeddings;
pub mod gateway;
pub(crate) mod gateway_request;
mod gateway_stream;
mod lifecycle_api;
mod mfa;
mod model_registration;
pub mod packages;
mod packages_api;
mod package_import;
pub mod media;
mod media_storage;
pub mod protocol;
mod quotas;
pub mod scheduler;
pub mod schema;
pub mod security;
pub(crate) mod security_api;
pub mod signing;
pub mod store;
mod telegram;
mod telegram_setup;
pub mod ws;

use crate::db_pg::{PgLivePool, PgPooledClient};
use serde_json::Value;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicI64, Ordering},
};
use tokio::sync::{Mutex, broadcast, mpsc};

pub(crate) const OUTBOUND_CAPACITY: usize = 64;

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Delivery {
    Enqueued,
    SessionUnavailable,
    Full,
    Closed,
}

pub struct Cluster {
    pub(crate) pool: Option<Arc<PgLivePool>>,
    pub(crate) owner: String,
    pub(crate) ownership: Mutex<Option<PgPooledClient>>,
    pub(crate) ready: AtomicBool,
    pub(crate) scheduler_started: AtomicBool,
    pub(crate) last_loop: AtomicI64,
    pub(crate) transports: dashmap::DashMap<String, (String, mpsc::Sender<Value>)>,
    pub(crate) events_tx: broadcast::Sender<()>,
    pub(crate) model_limiter: Option<Arc<crate::ratelimit::RateLimiter>>,
    pub(crate) signing: Option<Arc<signing::SigningService>>,
}

impl Cluster {
    pub fn new(pool: Option<Arc<PgLivePool>>) -> Arc<Self> {
        Self::with_model_limiter(pool, None)
    }

    pub(crate) fn with_model_limiter(
        pool: Option<Arc<PgLivePool>>,
        model_limiter: Option<Arc<crate::ratelimit::RateLimiter>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            pool,
            owner: protocol::identifier(),
            ownership: Mutex::new(None),
            ready: AtomicBool::new(false),
            scheduler_started: AtomicBool::new(false),
            last_loop: AtomicI64::new(0),
            transports: dashmap::DashMap::new(),
            events_tx: broadcast::channel(256).0,
            model_limiter,
            signing: signing::SigningService::from_env().ok().map(Arc::new),
        })
    }

    pub fn with_signing(pool: Arc<PgLivePool>, signing: signing::SigningService) -> Arc<Self> {
        let mut cluster = Self::new(Some(pool));
        Arc::get_mut(&mut cluster)
            .expect("new cluster is exclusive")
            .signing = Some(Arc::new(signing));
        cluster
    }

    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
            && chrono::Utc::now().timestamp() - self.last_loop.load(Ordering::Acquire) < 20
    }

    pub(crate) fn pool(&self) -> anyhow::Result<&Arc<PgLivePool>> {
        anyhow::ensure!(self.is_ready(), "cluster unavailable or recovering");
        self.pool
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("cluster requires PostgreSQL"))
    }

    pub(crate) async fn send(&self, worker: &str, session: &str, frame: Value) -> Delivery {
        let sender = self
            .transports
            .get(worker)
            .filter(|entry| entry.value().0 == session)
            .map(|entry| entry.value().1.clone());
        let Some(sender) = sender else {
            return Delivery::SessionUnavailable;
        };
        let failure = match sender.try_send(frame) {
            Ok(()) => return Delivery::Enqueued,
            Err(mpsc::error::TrySendError::Full(_)) => Delivery::Full,
            Err(mpsc::error::TrySendError::Closed(_)) => Delivery::Closed,
        };
        if self
            .transports
            .remove_if(worker, |_, entry| entry.0 == session)
            .is_some()
        {
            tracing::warn!(worker, session, reason = ?failure, capacity = sender.max_capacity(),
                "Forest outbound queue failed; disconnecting session, retaining leases until safe expiry");
            if self.disconnect(worker, session).await.is_err() {
                tracing::warn!(
                    worker,
                    session,
                    "Forest queue disconnect deferred; session and leases remain fenced by timeout"
                );
            }
        }
        failure
    }

    pub(crate) fn transport_is_current(&self, worker: &str, session: &str) -> bool {
        self.transports
            .get(worker)
            .is_some_and(|entry| entry.0 == session)
    }

    pub(crate) fn fence_transport(&self, worker: &str) {
        self.transports.remove(worker);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn outbound_queue_checks_real_capacity_and_session_fence() {
        let cluster = Cluster::new(None);
        let (sender, mut receiver) = mpsc::channel(OUTBOUND_CAPACITY);
        cluster
            .transports
            .insert("PC01".into(), ("current".into(), sender));
        assert_eq!(
            cluster
                .send("PC01", "previous", json!({"token":"never-log-this"}))
                .await,
            Delivery::SessionUnavailable
        );
        assert!(cluster.transport_is_current("PC01", "current"));
        for sequence in 0..OUTBOUND_CAPACITY {
            assert_eq!(
                cluster
                    .send("PC01", "current", json!({"sequence":sequence}))
                    .await,
                Delivery::Enqueued
            );
        }
        assert_eq!(receiver.len(), OUTBOUND_CAPACITY);
        assert_eq!(
            cluster
                .send("PC01", "current", json!({"token":"never-log-this"}))
                .await,
            Delivery::Full
        );
        assert!(!cluster.transport_is_current("PC01", "current"));
        assert_eq!(receiver.len(), OUTBOUND_CAPACITY);
        for sequence in 0..OUTBOUND_CAPACITY {
            assert_eq!(receiver.recv().await.unwrap()["sequence"], sequence);
        }
        assert!(receiver.recv().await.is_none());
        let (replacement, _receiver) = mpsc::channel(OUTBOUND_CAPACITY);
        cluster
            .transports
            .insert("PC01".into(), ("replacement".into(), replacement));
        assert_eq!(
            cluster.send("PC01", "current", json!({})).await,
            Delivery::SessionUnavailable
        );
        assert!(cluster.transport_is_current("PC01", "replacement"));
    }

    #[tokio::test]
    async fn outbound_closed_queue_is_distinct_and_removes_only_failed_session() {
        let cluster = Cluster::new(None);
        let (sender, receiver) = mpsc::channel(OUTBOUND_CAPACITY);
        drop(receiver);
        cluster
            .transports
            .insert("PC01".into(), ("closed".into(), sender));
        assert_eq!(
            cluster
                .send("PC01", "closed", json!({"payload":"never-log-this"}))
                .await,
            Delivery::Closed
        );
        assert!(!cluster.transport_is_current("PC01", "closed"));
        assert_eq!(
            cluster.send("PC01", "closed", json!({})).await,
            Delivery::SessionUnavailable
        );
    }

    #[tokio::test]
    async fn outbound_failure_retains_durable_lease_until_safe_expiry() {
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            return;
        };
        let root = std::env::temp_dir().join(format!("forest-outbound-{}", protocol::identifier()));
        std::fs::create_dir_all(&root).unwrap();
        let config = crate::db_pg::PgConfig::new(&url, root.to_str(), false, Some(4)).unwrap();
        let backend = crate::db_pg::PgBackend::connect(config).unwrap();
        let pool = backend.cluster_pool();
        let cluster = Cluster::new(Some(pool.clone()));
        cluster.recover().await.unwrap();
        let connection = pool.acquire().await.unwrap();
        connection.client().batch_execute("INSERT INTO model_versions(id,model_id,version,workload,runtime,manifest_json,manifest_sha256,signature_b64,min_vram_mb,min_disk_bytes,runtime_version) VALUES('queue-model','exact','1','text','llama.cpp','{}','sha256','signature',100,10,'r1')").await.unwrap();
        drop(connection);
        let token = cluster.enroll("PC01", "admin").await.unwrap();
        let auth = cluster.connect_worker("PC01", &token).await.unwrap();
        let registration = json!({"models":[{"model_id":"exact","version":"1","manifest_sha256":"sha256","runtime_version":"r1","verified":true,"is_loaded":true}],"vram_total_mb":1024,"vram_free_mb":1024,"disk_free_bytes":10000,"capacity":1,"runtime_healthy":true});
        cluster
            .register("PC01", &auth.session_id, &registration)
            .await
            .unwrap();
        let (sender, _receiver) = mpsc::channel(OUTBOUND_CAPACITY);
        cluster
            .attach_transport("PC01", &auth.session_id, sender)
            .await
            .unwrap();
        let request = json!({"workload":"text","model_id":"exact","model_version":"1","input":{"prompt":"hello"},"deadline_seconds":300});
        cluster.submit("owner", None, &request).await.unwrap();
        let assignment = cluster.reserve().await.unwrap().unwrap();
        for _ in 0..OUTBOUND_CAPACITY {
            assert_eq!(
                cluster
                    .send("PC01", &auth.session_id, json!({"type":"RECONCILE"}))
                    .await,
                Delivery::Enqueued
            );
        }
        assert_eq!(
            cluster
                .send(
                    "PC01",
                    &auth.session_id,
                    protocol::envelope("JOB_ASSIGN", &auth.session_id, assignment.clone())
                )
                .await,
            Delivery::Full
        );
        let connection = pool.acquire().await.unwrap();
        let lease = assignment["lease_id"].as_str().unwrap();
        let row = connection.client().query_one("SELECT l.released_at IS NULL AND l.expires_at>now(),a.status,s.status FROM resource_leases l JOIN job_attempts a ON a.attempt_id=l.attempt_id JOIN worker_sessions s ON s.session_id=a.session_id WHERE l.lease_id=$1", &[&lease]).await.unwrap();
        assert!(row.get::<_, bool>(0));
        assert_eq!(row.get::<_, String>(1), "RESERVED");
        assert_eq!(row.get::<_, String>(2), "disconnected");
        drop(connection);
        let mut frame = assignment.clone();
        frame["v"] = json!(1);
        frame["type"] = json!("JOB_ACCEPT");
        frame["seq"] = json!(1);
        frame["ts"] = json!(chrono::Utc::now().to_rfc3339());
        assert!(
            cluster
                .apply_frame(
                    "PC01",
                    &protocol::Frame::decode(&frame.to_string()).unwrap()
                )
                .await
                .is_err()
        );
        let next = cluster
            .connect_worker("PC01", auth.reconnect_token.as_deref().unwrap())
            .await
            .unwrap();
        cluster
            .register("PC01", &next.session_id, &registration)
            .await
            .unwrap();
        cluster.submit("owner", None, &request).await.unwrap();
        assert!(cluster.reserve().await.unwrap().is_none());
        let connection = pool.acquire().await.unwrap();
        connection
            .client()
            .execute(
                "UPDATE resource_leases SET expires_at=now()-interval '1 second' WHERE lease_id=$1",
                &[&lease],
            )
            .await
            .unwrap();
        drop(connection);
        cluster.tick().await.unwrap();
        assert!(cluster.reserve().await.unwrap().is_none());
        cluster
            .heartbeat(
                "PC01",
                &next.session_id,
                &json!({"runtime_healthy":true,"loaded_models":[]}),
            )
            .await
            .unwrap();
        let recovered = cluster.reserve().await.unwrap().unwrap();
        assert_eq!(recovered["session_id"], next.session_id);
        assert_ne!(recovered["attempt_id"], assignment["attempt_id"]);
        assert_ne!(recovered["lease_id"], assignment["lease_id"]);
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
mod endpoint_multimodal_tests;
