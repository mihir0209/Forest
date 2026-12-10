use super::{
    Cluster, protocol,
    store::{event, guard},
};
use anyhow::{Result, ensure};
use serde_json::{Value, json};
use std::sync::{Arc, atomic::Ordering};
use tokio_postgres::Transaction;

impl Cluster {
    pub async fn recover(&self) -> Result<()> {
        let mut ownership = self.ownership.lock().await;
        ensure!(ownership.is_none(), "master already initialized");
        let pool = self
            .pool
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("cluster requires PostgreSQL"))?;
        let mut connection = pool.acquire().await?;
        connection.mark_broken();
        let locked:bool=connection.client().query_one("SELECT pg_try_advisory_lock(hashtextextended('forest-master:'||current_database()||':'||current_schema(),0))", &[]).await?.get(0);
        ensure!(locked, "another master owns this cluster");
        let transaction = connection.client_mut().transaction().await?;
        transaction.execute("INSERT INTO cluster_master(singleton,owner_id,renewed_at) VALUES(true,$1,now()) ON CONFLICT(singleton) DO UPDATE SET owner_id=$1,renewed_at=now()", &[&self.owner]).await?;
        // The advisory lock proves there is no live predecessor; fence every prior epoch,
        // including sessions created by this same Cluster after a connection reset.
        transaction.execute("UPDATE worker_sessions SET status='fenced',disconnected_at=now() WHERE status='active'", &[]).await?;
        transaction.execute("UPDATE workers SET status='offline',runtime_healthy=false,active_session_id=NULL", &[]).await?;
        transaction
            .execute("UPDATE worker_models SET is_loaded=false", &[])
            .await?;
        reconcile(&transaction).await?;
        super::alerts::capture(&transaction).await?;
        transaction.commit().await?;
        *ownership = Some(connection);
        self.last_loop
            .store(chrono::Utc::now().timestamp(), Ordering::Release);
        self.ready.store(true, Ordering::Release);
        Ok(())
    }

    pub fn start(self: &Arc<Self>) {
        if self.scheduler_started.swap(true, Ordering::AcqRel) {
            return;
        }
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut failures = 0u32;
            loop {
                let Some(cluster) = weak.upgrade() else {
                    return;
                };
                if cluster.recover().await.is_err() {
                    cluster.mark_unready().await;
                    failures = failures.saturating_add(1);
                    tracing::warn!(
                        "Forest cluster unavailable; retrying PostgreSQL ownership and recovery"
                    );
                    drop(cluster);
                    tokio::time::sleep(recovery_backoff(failures)).await;
                    continue;
                }
                failures = 0;
                drop(cluster);
                let mut delivery = tokio::task::JoinSet::new();
                'scheduler: loop {
                    let Some(cluster) = weak.upgrade() else {
                        return;
                    };
                    if cluster.tick().await.is_err() {
                        tracing::error!(
                            "Forest master scheduler failed; fencing runtime transports before recovery"
                        );
                        drop(cluster);
                        break;
                    }
                    while let Some(result) = delivery.try_join_next() {
                        if result.is_err() {
                            tracing::warn!(
                                "Forest notification task stopped; retrying independently"
                            );
                        }
                    }
                    if delivery.is_empty() {
                        let weak = weak.clone();
                        delivery.spawn(async move {
                            if let Some(cluster) = weak.upgrade() {
                                let result = tokio::time::timeout(
                                    std::time::Duration::from_secs(25),
                                    cluster.dispatch_alert_outbox(),
                                )
                                .await;
                                if !matches!(result, Ok(Ok(_))) {
                                    tracing::warn!("Forest notification batch deferred");
                                }
                            }
                            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                        });
                    }
                    for _ in 0..32 {
                        match cluster.reserve().await {
                            Ok(Some(assignment)) => {
                                let worker = assignment["worker_id"].as_str().unwrap_or_default();
                                let session = assignment["session_id"].as_str().unwrap_or_default();
                                cluster
                                    .send(
                                        worker,
                                        session,
                                        protocol::envelope(
                                            "JOB_ASSIGN",
                                            session,
                                            assignment.clone(),
                                        ),
                                    )
                                    .await;
                            }
                            Ok(None) => break,
                            Err(_) => {
                                tracing::error!(
                                    "Forest scheduler reservation failed; retrying after cleanup"
                                );
                                break 'scheduler;
                            }
                        }
                    }
                    drop(cluster);
                    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                }
                if let Some(cluster) = weak.upgrade() {
                    cluster.mark_unready().await;
                } else {
                    return;
                }
                delivery.abort_all();
                while delivery.join_next().await.is_some() {}
                failures = failures.saturating_add(1);
                tokio::time::sleep(recovery_backoff(failures)).await;
            }
        });
    }

    async fn mark_unready(&self) {
        self.ready.store(false, Ordering::Release);
        self.transports.clear();
        let mut ownership = self.ownership.lock().await;
        if let Some(mut connection) = ownership.take() {
            // A retained connection can still own the session advisory lock even after
            // another query reports a broken connection. Never return it to the pool.
            connection.mark_broken();
        }
    }

    pub async fn tick(&self) -> Result<()> {
        let mut ownership = self.ownership.lock().await;
        let connection = ownership
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("master not recovered"))?;
        connection.client().simple_query("SELECT 1").await?;
        let transaction = connection.client_mut().transaction().await?;
        ensure!(
            transaction
                .execute(
                    "UPDATE cluster_master SET renewed_at=now() WHERE singleton AND owner_id=$1",
                    &[&self.owner]
                )
                .await?
                == 1,
            "master ownership lost"
        );
        transaction.execute("UPDATE workers SET status='stale',runtime_healthy=false WHERE status='online' AND (last_heartbeat_at IS NULL OR last_heartbeat_at<=now()-interval '20 seconds')", &[]).await?;
        transaction.execute("UPDATE worker_sessions s SET status='fenced',disconnected_at=now() FROM workers w WHERE w.active_session_id=s.session_id AND w.status='stale' AND s.status='active'", &[]).await?;
        transaction.execute("UPDATE workers w SET status='offline',runtime_healthy=false,active_session_id=NULL WHERE active_session_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM worker_sessions s JOIN worker_credentials c ON c.id=s.credential_id AND c.worker_id=s.worker_id WHERE s.session_id=w.active_session_id AND s.worker_id=w.id AND s.master_id=$1 AND s.status='active' AND c.revoked_at IS NULL AND (c.expires_at IS NULL OR c.expires_at>now()))", &[&self.owner]).await?;
        transaction.execute("UPDATE worker_models m SET is_loaded=false FROM workers w WHERE m.worker_id=w.id AND (w.status<>'online' OR NOT w.runtime_healthy OR w.active_session_id IS NULL)", &[]).await?;
        reconcile(&transaction).await?;
        transaction.commit().await?;
        self.last_loop
            .store(chrono::Utc::now().timestamp(), Ordering::Release);
        let _ = self.events_tx.send(());
        for frame in self.reconcile_deployments().await? {
            self.send(
                frame["worker_id"].as_str().unwrap_or_default(),
                frame["session_id"].as_str().unwrap_or_default(),
                frame.clone(),
            )
            .await;
        }
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        super::alerts::capture(&transaction).await?;
        transaction.commit().await?;
        drop(connection);
        drop(ownership);
        self.recover_telegram_updates().await?;
        Ok(())
    }

    pub async fn reserve(&self) -> Result<Option<Value>> {
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        guard(&transaction, &self.owner).await?;
        let jobs=transaction.query("SELECT j.id,j.model_id,j.model_version,j.request_json::text,EXTRACT(EPOCH FROM j.deadline_at)::bigint,m.min_vram_mb,m.min_disk_bytes,m.manifest_json::text,m.runtime FROM jobs j JOIN model_versions m ON m.model_id=j.model_id AND m.version=j.model_version WHERE j.status='QUEUED' AND NOT j.cancel_requested AND j.deadline_at>now() AND NOT m.deprecated AND (SELECT count(*) FROM job_attempts a WHERE a.job_id=j.id)<j.max_attempts ORDER BY j.priority+EXTRACT(EPOCH FROM(now()-j.created_at))/60-(SELECT count(*) FROM jobs active WHERE active.user_id=j.user_id AND active.status IN ('RESERVED','RUNNING')) DESC,j.created_at,j.id LIMIT 32 FOR UPDATE OF j SKIP LOCKED", &[]).await?;
        for job in jobs {
            let model: &str = job.get(1);
            let version: &str = job.get(2);
            let endpoint = job.get::<_, &str>(8) == "openai-compatible";
            let resource_class = if endpoint { "endpoint" } else { "gpu" };
            let cold_vram: i64 = if endpoint {
                job.get(5)
            } else {
                job.get::<_, i64>(5).max(1)
            };
            let manifest: Value = serde_json::from_str(job.get(7))?;
            if endpoint != (manifest["runtime"] == "openai-compatible") {
                continue;
            }
            let Ok(execution_vram) = execution_vram(&manifest, cold_vram) else {
                continue;
            };
            let disk: i64 = job.get(6);
            let request: Value = serde_json::from_str(job.get(3))?;
            let workload = request["workload"].as_str().unwrap_or_default();
            let output_tokens = output_budget(&request);
            let worker = transaction
                .query_opt(
                    include_str!("scheduler_rank.sql"),
                    &[
                        &model,
                        &version,
                        &cold_vram,
                        &disk,
                        &self.owner,
                        &execution_vram,
                        &workload,
                        &output_tokens,
                        &resource_class,
                    ],
                )
                .await?;
            let Some(worker) = worker else { continue };
            let id: &str = job.get(0);
            let worker_id: &str = worker.get(0);
            let session: &str = worker.get(1);
            let vram: i64 = worker.get(2);
            let loaded: bool = worker.get(3);
            let capacity=transaction.query_one("SELECT w.capacity>COALESCE(sum(l.slots_reserved),0) AND w.vram_free_mb-COALESCE(sum(l.vram_mb_reserved),0)>=$2::bigint AND w.status='online' AND NOT w.drained AND w.runtime_healthy AND w.last_heartbeat_at>now()-interval '20 seconds' AND w.disk_free_bytes >= $3::bigint AND w.active_session_id=$4 AND EXISTS(SELECT 1 FROM worker_sessions s JOIN workers registered ON registered.id=s.worker_id JOIN worker_credentials c ON c.id=s.credential_id WHERE s.session_id=$4 AND s.status='active' AND s.registered AND s.master_id=$5 AND c.revoked_at IS NULL AND ($9::text<>'endpoint' OR registered.capacity=1)) AND NOT EXISTS(SELECT 1 FROM deployment_targets t WHERE t.worker_id=w.id AND t.status='RUNNING') AND EXISTS(SELECT 1 FROM worker_models m WHERE m.worker_id=w.id AND m.model_id=$6 AND m.version=$7 AND m.state='active' AND m.verified_at IS NOT NULL AND m.is_loaded=$8 AND m.resource_class=$9) FROM workers w LEFT JOIN resource_leases l ON l.worker_id=w.id AND l.released_at IS NULL AND l.expires_at>now() WHERE w.id=$1 GROUP BY w.id", &[&worker_id,&vram,&disk,&session,&self.owner,&model,&version,&loaded,&resource_class]).await?;
            if !capacity.get::<_, bool>(0) {
                continue;
            }
            let attempt = protocol::identifier();
            let lease = protocol::identifier();
            transaction.execute("INSERT INTO job_attempts(attempt_id,job_id,attempt_no,worker_id,session_id,status) SELECT $1,$2,COALESCE(max(attempt_no),0)+1,$3,$4,'RESERVED' FROM job_attempts WHERE job_id=$2", &[&attempt,&id,&worker_id,&session]).await?;
            let lease_expires_at: String = transaction.query_one("INSERT INTO resource_leases(lease_id,worker_id,attempt_id,slots_reserved,vram_mb_reserved,expires_at,resource_class) SELECT $1,$2,$3,1,$4,LEAST(deadline_at,now()+interval '20 seconds'),$6 FROM jobs WHERE id=$5 RETURNING json_build_object('expires_at',expires_at)->>'expires_at'", &[&lease,&worker_id,&attempt,&vram,&id,&resource_class]).await?.get(0);
            transaction
                .execute("UPDATE jobs SET status='RESERVED' WHERE id=$1", &[&id])
                .await?;
            event(
                &transaction,
                id,
                None,
                0,
                "status",
                json!({"status":"RESERVED","attempt_id":attempt,"loaded_at_reservation":loaded}),
            )
            .await?;
            let deadline = chrono::DateTime::<chrono::Utc>::from_timestamp(job.get(4), 0)
                .ok_or_else(|| anyhow::anyhow!("invalid stored deadline"))?
                .to_rfc3339();
            let assignment = json!({"job_id":id,"worker_id":worker_id,"session_id":session,"attempt_id":attempt,"lease_id":lease,"model_id":model,"model_version":version,"request":request,"deadline_at":deadline,"lease_seconds":20,"lease_expires_at":lease_expires_at});
            transaction.commit().await?;
            let _ = self.events_tx.send(());
            return Ok(Some(assignment));
        }
        transaction.commit().await?;
        Ok(None)
    }
}

fn recovery_backoff(failures: u32) -> std::time::Duration {
    std::time::Duration::from_secs(1u64 << failures.saturating_sub(1).min(5))
}

fn output_budget(request: &Value) -> i64 {
    let input = &request["input"];
    input["max_completion_tokens"]
        .as_u64()
        .or_else(|| input["max_tokens"].as_u64())
        .unwrap_or(512)
        .clamp(1, 8192) as i64
}

pub(crate) fn execution_vram(manifest: &Value, cold_vram: i64) -> Result<i64> {
    if manifest["runtime"] == "openai-compatible" {
        ensure!(
            cold_vram == 0 && manifest.get("execution_vram_mb").is_none(),
            "Endpoint profiles cannot reserve or prove GPU memory"
        );
        let profile: super::signing::EndpointMetadata =
            serde_json::from_value(manifest["endpoint_profile"].clone())?;
        profile.validate()?;
        return Ok(0);
    }
    match manifest.get("execution_vram_mb") {
        None => Ok(cold_vram.max(1)),
        Some(value) => value
            .as_i64()
            .filter(|value| (0..=1_048_576).contains(value))
            .map(|value| value.max(1))
            .ok_or_else(|| anyhow::anyhow!("invalid execution VRAM profile")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loaded_execution_profile_requires_a_bounded_integer_and_positive_reservation() {
        assert_eq!(execution_vram(&json!({}), 28672).unwrap(), 28672);
        assert_eq!(execution_vram(&json!({}), 0).unwrap(), 1);
        for (profile, expected) in [(0, 1), (1, 1), (1024, 1024), (1_048_576, 1_048_576)] {
            assert_eq!(
                execution_vram(&json!({"execution_vram_mb":profile}), 28672).unwrap(),
                expected
            );
        }
        for profile in [
            json!(-1),
            json!(1_048_577),
            json!(1.5),
            json!("1024"),
            Value::Null,
            json!(true),
            json!(u64::MAX),
        ] {
            assert!(
                execution_vram(&json!({"execution_vram_mb":profile}), 28672).is_err(),
                "{profile}"
            );
        }
    }
}

#[cfg(test)]
mod recovery_tests {
    use super::*;
    use crate::{config::Config, db::Database};

    #[tokio::test]
    async fn scheduler_reacquires_after_owner_connection_loss_and_fences_same_owner_sessions() {
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            eprintln!("TEST_DATABASE_URL absent; scheduler recovery integration skipped");
            return;
        };
        let root = std::env::temp_dir().join(format!(
            "forest-scheduler-recovery-{}",
            protocol::identifier()
        ));
        let config = Config {
            data_dir: root.clone(),
            ..Default::default()
        };
        let db = Database::open_postgres(&config, &url).unwrap();
        let pool = db.pg_backend().unwrap().cluster_pool();
        let schema = crate::db_pg::PgConfig::new(&url, root.to_str(), false, Some(4))
            .unwrap()
            .schema
            .unwrap();
        let holder = Cluster::new(Some(pool.clone()));
        holder.recover().await.unwrap();
        let cluster = Cluster::new(Some(pool.clone()));
        cluster.start();
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        assert!(
            !cluster.is_ready(),
            "scheduler must not steal a live master's advisory lock"
        );
        drop(holder);
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !cluster.is_ready() {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();

        let enrollment = cluster.enroll("worker_15", "test-admin").await.unwrap();
        let auth = cluster
            .connect_worker("worker_15", &enrollment)
            .await
            .unwrap();
        let (sender, _receiver) = tokio::sync::mpsc::channel(4);
        cluster
            .transports
            .insert("worker_15".into(), (auth.session_id.clone(), sender));
        let pid: i32 = {
            let ownership = cluster.ownership.lock().await;
            ownership
                .as_ref()
                .unwrap()
                .client()
                .query_one("SELECT pg_backend_pid()", &[])
                .await
                .unwrap()
                .get(0)
        };
        let killer = pool.acquire().await.unwrap();
        let terminated: bool = killer
            .client()
            .query_one("SELECT pg_terminate_backend($1)", &[&pid])
            .await
            .unwrap()
            .get(0);
        assert!(
            terminated,
            "test must terminate the retained advisory-lock connection"
        );
        drop(killer);

        let mut saw_unready = false;
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            loop {
                if !cluster.is_ready() {
                    saw_unready = true;
                }
                if saw_unready && cluster.is_ready() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
        assert!(
            cluster.transports.is_empty(),
            "reacquisition must discard stale runtime senders"
        );
        let connection = pool.acquire().await.unwrap();
        let status: String = connection
            .client()
            .query_one(
                "SELECT status FROM worker_sessions WHERE session_id=$1",
                &[&auth.session_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(
            status, "fenced",
            "recovery must fence old sessions even when owner_id is unchanged"
        );
        let owner: String = connection
            .client()
            .query_one("SELECT owner_id FROM cluster_master WHERE singleton", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(owner, cluster.owner);
        drop(connection);

        drop(cluster);
        drop(db);
        let cleanup = pool.acquire().await.unwrap();
        cleanup
            .client()
            .batch_execute(&format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"))
            .await
            .unwrap();
        drop(cleanup);
        drop(pool);
        let _ = std::fs::remove_dir_all(root);
    }
}

async fn reconcile(transaction: &Transaction<'_>) -> Result<()> {
    let jobs=transaction.query("SELECT j.id,j.status,j.cancel_requested,j.deadline_at<=now(),j.max_attempts FROM jobs j WHERE j.status IN ('QUEUED','RESERVED','RUNNING','INTERRUPTED') OR EXISTS(SELECT 1 FROM job_attempts a JOIN resource_leases l USING(attempt_id) WHERE a.job_id=j.id AND l.released_at IS NULL AND l.expires_at<=now()) ORDER BY j.id FOR UPDATE OF j SKIP LOCKED", &[]).await?;
    for job in jobs {
        let id: &str = job.get(0);
        let old: &str = job.get(1);
        let cancelled: bool = job.get(2);
        let expired: bool = job.get(3);
        let attempts=transaction.query("SELECT a.attempt_id,a.worker_id FROM job_attempts a JOIN resource_leases l USING(attempt_id) WHERE a.job_id=$1 AND l.released_at IS NULL AND l.expires_at<=now() FOR UPDATE OF a,l", &[&id]).await?;
        for attempt in &attempts {
            let worker: &str = attempt.get(1);
            let attempt: &str = attempt.get(0);
            transaction
                .execute(
                    "UPDATE workers SET runtime_healthy=false WHERE id=$1",
                    &[&worker],
                )
                .await?;
            transaction
                .execute(
                    "UPDATE worker_models SET is_loaded=false WHERE worker_id=$1",
                    &[&worker],
                )
                .await?;
            transaction.execute("UPDATE job_attempts SET status=CASE WHEN $2 THEN 'CANCELLED' ELSE 'INTERRUPTED' END,ended_at=now(),error_reason='lease expired' WHERE attempt_id=$1 AND status IN ('RESERVED','RUNNING')", &[&attempt,&cancelled]).await?;
            transaction.execute("UPDATE resource_leases SET released_at=now() WHERE attempt_id=$1 AND released_at IS NULL", &[&attempt]).await?;
        }
        let counts=transaction.query_one("SELECT count(*),count(*) FILTER(WHERE status IN ('RESERVED','RUNNING')),EXISTS(SELECT 1 FROM job_events WHERE job_id=$1 AND event_type='token') FROM job_attempts WHERE job_id=$1", &[&id]).await?;
        let count: i64 = counts.get(0);
        let active: i64 = counts.get(1);
        if cancelled {
            continue;
        }
        if expired {
            if ["QUEUED", "RESERVED", "RUNNING", "INTERRUPTED"].contains(&old) {
                transaction.execute("UPDATE jobs SET status='FAILED',completed_at=now(),error_json='{\"code\":\"deadline_exceeded\"}' WHERE id=$1", &[&id]).await?;
                event(
                    transaction,
                    id,
                    None,
                    0,
                    "error",
                    json!({"status":"FAILED","code":"deadline_exceeded"}),
                )
                .await?;
                transaction.execute("INSERT INTO outbox(topic,payload_json) VALUES('job.failed',$1::text::jsonb)", &[&json!({"job_id":id,"reason":"deadline_exceeded"}).to_string()]).await?;
            }
        } else if active == 0
            && (old == "INTERRUPTED" || !attempts.is_empty())
            && ["RESERVED", "RUNNING", "INTERRUPTED"].contains(&old)
        {
            event(
                transaction,
                id,
                None,
                0,
                "status",
                json!({"status":"INTERRUPTED"}),
            )
            .await?;
            if counts.get::<_, bool>(2) {
                event(
                    transaction,
                    id,
                    None,
                    0,
                    "reset",
                    json!({"reason":"attempt_interrupted"}),
                )
                .await?;
            }
            let status = if count < i64::from(job.get::<_, i32>(4)) {
                "QUEUED"
            } else {
                "FAILED"
            };
            transaction.execute("UPDATE jobs SET status=$2,completed_at=CASE WHEN $2='FAILED' THEN now() ELSE NULL END WHERE id=$1", &[&id,&status]).await?;
            event(
                transaction,
                id,
                None,
                0,
                if status == "FAILED" {
                    "error"
                } else {
                    "status"
                },
                json!({"status":status}),
            )
            .await?;
            if status == "FAILED" {
                transaction.execute("INSERT INTO outbox(topic,payload_json) VALUES('job.failed',$1::text::jsonb)", &[&json!({"job_id":id,"reason":"attempts_exhausted"}).to_string()]).await?;
            }
        }
    }
    Ok(())
}
