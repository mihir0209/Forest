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
        transaction.execute("UPDATE worker_sessions SET status='fenced',disconnected_at=now() WHERE status='active' AND master_id IS DISTINCT FROM $1", &[&self.owner]).await?;
        transaction.execute("UPDATE workers SET status='offline',runtime_healthy=false WHERE active_session_id IN (SELECT session_id FROM worker_sessions WHERE status<>'active')", &[]).await?;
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
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            let Some(cluster) = weak.upgrade() else {
                return;
            };
            if cluster.recover().await.is_err() {
                tracing::warn!(
                    "Forest cluster unavailable: PostgreSQL recovery or master ownership failed"
                );
                return;
            }
            drop(cluster);
            // One supervised delivery batch at a time. Dropping this set when
            // ownership/scheduling stops also cancels outstanding external I/O.
            let mut delivery = tokio::task::JoinSet::new();
            'scheduler: loop {
                let Some(cluster) = weak.upgrade() else { break };
                if cluster.tick().await.is_err() {
                    cluster.ready.store(false, Ordering::Release);
                    cluster.transports.clear();
                    tracing::error!(
                        "Forest master stopped: durable scheduler or ownership health check failed"
                    );
                    break;
                }
                while let Some(result) = delivery.try_join_next() {
                    if result.is_err() {
                        tracing::warn!("Forest notification task stopped; retrying independently");
                    }
                }
                if delivery.is_empty() {
                    let weak = weak.clone();
                    delivery.spawn(async move {
                        if let Some(cluster) = weak.upgrade() {
                            // Keep batches shorter than the durable30s row lease.
                            let result = tokio::time::timeout(
                                std::time::Duration::from_secs(25),
                                cluster.dispatch_alert_outbox(),
                            ).await;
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
                                    protocol::envelope("JOB_ASSIGN", session, assignment.clone()),
                                )
                                .await;
                        }
                        Ok(None) => break,
                        Err(_) => {
                            cluster.ready.store(false, Ordering::Release);
                            cluster.transports.clear();
                            tracing::error!(
                                "Forest scheduler stopped after a failed reservation loop"
                            );
                            break 'scheduler;
                        }
                    }
                }
                drop(cluster);
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            }
        });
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
        transaction.execute("UPDATE workers SET status='stale',runtime_healthy=false WHERE status='online' AND last_heartbeat_at<=now()-interval '20 seconds'", &[]).await?;
        transaction.execute("UPDATE worker_models m SET is_loaded=false FROM workers w WHERE m.worker_id=w.id AND (w.status<>'online' OR NOT w.runtime_healthy)", &[]).await?;
        transaction.execute("UPDATE worker_sessions s SET status='fenced',disconnected_at=now() FROM workers w WHERE w.active_session_id=s.session_id AND w.status='stale' AND s.status='active'", &[]).await?;
        reconcile(&transaction).await?;
        transaction.commit().await?;
        self.last_loop
            .store(chrono::Utc::now().timestamp(), Ordering::Release);
        let _ = self.events_tx.send(());
        for frame in self.reconcile_deployments().await? {
            self.send(frame["worker_id"].as_str().unwrap_or_default(), frame["session_id"].as_str().unwrap_or_default(),frame.clone()).await;
        }
        let mut connection=self.pool()?.acquire().await?;
        let transaction=connection.client_mut().transaction().await?;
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
        let jobs=transaction.query("SELECT j.id,j.model_id,j.model_version,j.request_json::text,EXTRACT(EPOCH FROM j.deadline_at)::bigint,m.min_vram_mb,m.min_disk_bytes,m.manifest_json::text FROM jobs j JOIN model_versions m ON m.model_id=j.model_id AND m.version=j.model_version WHERE j.status='QUEUED' AND NOT j.cancel_requested AND j.deadline_at>now() AND NOT m.deprecated AND (SELECT count(*) FROM job_attempts a WHERE a.job_id=j.id)<j.max_attempts ORDER BY j.priority+EXTRACT(EPOCH FROM(now()-j.created_at))/60-(SELECT count(*) FROM jobs active WHERE active.user_id=j.user_id AND active.status IN ('RESERVED','RUNNING')) DESC,j.created_at,j.id LIMIT 32 FOR UPDATE OF j SKIP LOCKED", &[]).await?;
        for job in jobs {
            let model: &str = job.get(1);
            let version: &str = job.get(2);
            let cold_vram: i64 = job.get::<_, i64>(5).max(1);
            let manifest: Value = serde_json::from_str(job.get(7))?;
            let Ok(execution_vram) = execution_vram(&manifest, cold_vram) else {
                continue;
            };
            let disk: i64 = job.get(6);
            let request: Value = serde_json::from_str(job.get(3))?;
            let workload = request["workload"].as_str().unwrap_or_default();
            let output_tokens = output_budget(&request);
            let worker = transaction.query_opt(
                include_str!("scheduler_rank.sql"),
                &[&model, &version, &cold_vram, &disk, &self.owner, &execution_vram, &workload, &output_tokens],
            ).await?;
            let Some(worker) = worker else { continue };
            let id: &str = job.get(0);
            let worker_id: &str = worker.get(0);
            let session: &str = worker.get(1);
            let vram: i64 = worker.get(2);
            let loaded: bool = worker.get(3);
            let capacity=transaction.query_one("SELECT w.capacity>COALESCE(sum(l.slots_reserved),0) AND w.vram_free_mb-COALESCE(sum(l.vram_mb_reserved),0)>=$2::bigint AND w.status='online' AND NOT w.drained AND w.runtime_healthy AND w.last_heartbeat_at>now()-interval '20 seconds' AND w.disk_free_bytes >= $3::bigint AND w.active_session_id=$4 AND EXISTS(SELECT 1 FROM worker_sessions s JOIN worker_credentials c ON c.id=s.credential_id WHERE s.session_id=$4 AND s.status='active' AND s.registered AND s.master_id=$5 AND c.revoked_at IS NULL) AND NOT EXISTS(SELECT 1 FROM deployment_targets t WHERE t.worker_id=w.id AND t.status='RUNNING') AND EXISTS(SELECT 1 FROM worker_models m WHERE m.worker_id=w.id AND m.model_id=$6 AND m.version=$7 AND m.state='active' AND m.verified_at IS NOT NULL AND m.is_loaded=$8) FROM workers w LEFT JOIN resource_leases l ON l.worker_id=w.id AND l.released_at IS NULL AND l.expires_at>now() WHERE w.id=$1 GROUP BY w.id", &[&worker_id,&vram,&disk,&session,&self.owner,&model,&version,&loaded]).await?;
            if !capacity.get::<_, bool>(0) {
                continue;
            }
            let attempt = protocol::identifier();
            let lease = protocol::identifier();
            transaction.execute("INSERT INTO job_attempts(attempt_id,job_id,attempt_no,worker_id,session_id,status) SELECT $1,$2,COALESCE(max(attempt_no),0)+1,$3,$4,'RESERVED' FROM job_attempts WHERE job_id=$2", &[&attempt,&id,&worker_id,&session]).await?;
            transaction.execute("INSERT INTO resource_leases(lease_id,worker_id,attempt_id,slots_reserved,vram_mb_reserved,expires_at) SELECT $1,$2,$3,1,$4,LEAST(deadline_at,now()+interval '20 seconds') FROM jobs WHERE id=$5", &[&lease,&worker_id,&attempt,&vram,&id]).await?;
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
            let assignment = json!({"job_id":id,"worker_id":worker_id,"session_id":session,"attempt_id":attempt,"lease_id":lease,"model_id":model,"model_version":version,"request":request,"deadline_at":deadline,"lease_seconds":20});
            transaction.commit().await?;
            let _ = self.events_tx.send(());
            return Ok(Some(assignment));
        }
        transaction.commit().await?;
        Ok(None)
    }
}

fn output_budget(request: &Value) -> i64 {
    let input = &request["input"];
    input["max_completion_tokens"].as_u64()
        .or_else(|| input["max_tokens"].as_u64())
        .unwrap_or(512)
        .clamp(1, 8192) as i64
}

pub(crate) fn execution_vram(manifest: &Value, cold_vram: i64) -> Result<i64> {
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
