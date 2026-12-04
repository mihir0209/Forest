pub mod api;
pub mod media;
mod media_storage;
pub mod gateway;
mod gateway_request;
mod gateway_stream;
pub mod protocol;
pub mod scheduler;
pub mod schema;
pub mod store;
mod dashboard;
pub mod ws;
pub mod signing;
pub mod deployments;
mod lifecycle_api;
pub mod security;
pub(crate) mod security_api;
mod quotas;
mod telegram;
pub mod alerts;

use crate::db_pg::{PgLivePool, PgPooledClient};
use serde_json::Value;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicI64, Ordering},
};
use tokio::sync::{Mutex, broadcast, mpsc};

pub struct Cluster {
    pub(crate) pool: Option<Arc<PgLivePool>>,
    pub(crate) owner: String,
    pub(crate) ownership: Mutex<Option<PgPooledClient>>,
    pub(crate) ready: AtomicBool,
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
            last_loop: AtomicI64::new(0),
            transports: dashmap::DashMap::new(),
            events_tx: broadcast::channel(256).0,
            model_limiter,
            signing: signing::SigningService::from_env().ok().map(Arc::new),
        })
    }

    pub fn with_signing(pool: Arc<PgLivePool>, signing: signing::SigningService) -> Arc<Self> {
        let mut cluster = Self::new(Some(pool));
        Arc::get_mut(&mut cluster).expect("new cluster is exclusive").signing = Some(Arc::new(signing));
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

    pub(crate) async fn send(&self, worker: &str, session: &str, frame: Value) {
        let sender = self
            .transports
            .get(worker)
            .filter(|entry| entry.value().0 == session)
            .map(|entry| entry.value().1.clone());
        if let Some(sender) = sender {
            let _ = sender.try_send(frame);
        }
    }

    pub(crate) fn fence_transport(&self, worker: &str) {
        self.transports.remove(worker);
    }
}
