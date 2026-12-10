use super::{
    Cluster,
    protocol::{self, Frame},
};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use tokio_postgres::{Row, Transaction};

pub(crate) fn row_json(row: &Row) -> Result<Value> {
    Ok(serde_json::from_str(row.get::<_, &str>(0))?)
}

pub(crate) async fn guard(transaction: &Transaction<'_>, owner: &str) -> Result<()> {
    ensure!(transaction.query_opt("SELECT owner_id FROM cluster_master WHERE singleton AND owner_id=$1 AND renewed_at > now()-interval '20 seconds' FOR SHARE", &[&owner]).await?.is_some(), "master ownership lost");
    Ok(())
}

pub(crate) async fn event(
    transaction: &Transaction<'_>,
    job: &str,
    attempt: Option<&str>,
    seq: i64,
    kind: &str,
    payload: Value,
) -> Result<()> {
    transaction.execute("INSERT INTO job_events(job_id,attempt_id,seq,event_type,payload_json) VALUES($1,$2,$3,$4,$5::text::jsonb)", &[&job,&attempt,&seq,&kind,&payload.to_string()]).await?;
    transaction.execute("SELECT pg_notify('nr_inv_'||regexp_replace(current_schema(),'[^a-zA-Z0-9_]','_','g'),'cluster:job')", &[]).await?;
    Ok(())
}

pub(crate) async fn audit(
    transaction: &Transaction<'_>,
    actor: &str,
    target: &str,
    action: &str,
) -> Result<()> {
    transaction.execute("INSERT INTO audit_log(actor_user_id,actor_json,target,action,outcome,correlation_id) VALUES((SELECT id FROM users WHERE id=$4),$1::text::jsonb,$2,$3,'success',$5)", &[&json!({"id":actor}).to_string(),&target,&action,&actor,&protocol::identifier()]).await?;
    Ok(())
}

pub struct WorkerAuth {
    pub session_id: String,
    pub reconnect_token: Option<String>,
}

#[derive(Debug)]
pub(crate) struct UnsupportedWorkload;
impl std::fmt::Display for UnsupportedWorkload {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("unsupported model workload or capability")
    }
}
impl std::error::Error for UnsupportedWorkload {}

#[derive(Debug)]
pub(crate) struct MediaStorageUnavailable;
impl std::fmt::Display for MediaStorageUnavailable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("approved media storage unavailable")
    }
}
impl std::error::Error for MediaStorageUnavailable {}

impl Cluster {
    pub async fn enroll(&self, worker: &str, actor: &str) -> Result<String> {
        ensure!(
            crate::worker::config::validate_worker_id(worker).is_ok(),
            "invalid worker id"
        );
        let token = protocol::identifier();
        let id = protocol::identifier();
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        guard(&transaction, &self.owner).await?;
        transaction
            .execute(
                "INSERT INTO workers(id) VALUES($1) ON CONFLICT DO NOTHING",
                &[&worker],
            )
            .await?;
        transaction
            .query_one("SELECT id FROM workers WHERE id=$1 FOR UPDATE", &[&worker])
            .await?;
        revoke_in(&transaction, worker).await?;
        transaction.execute("INSERT INTO worker_credentials(id,worker_id,token_hash,token_prefix,credential_kind,expires_at) VALUES($1,$2,$3,$4,'enrollment',now()+interval '15 minutes')", &[&id,&worker,&protocol::token_hash(&token),&&token[..8]]).await?;
        audit(&transaction, actor, worker, "worker.enroll").await?;
        self.fence_transport(worker);
        transaction.commit().await?;
        Ok(token)
    }

    pub async fn revoke(&self, worker: &str, actor: &str) -> Result<()> {
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        guard(&transaction, &self.owner).await?;
        ensure!(
            transaction
                .query_opt("SELECT id FROM workers WHERE id=$1 FOR UPDATE", &[&worker])
                .await?
                .is_some(),
            "worker not found"
        );
        revoke_in(&transaction, worker).await?;
        audit(&transaction, actor, worker, "worker.revoke").await?;
        self.fence_transport(worker);
        transaction.commit().await?;
        Ok(())
    }

    pub async fn connect_worker(&self, worker: &str, token: &str) -> Result<WorkerAuth> {
        ensure!(token.len() == 48, "invalid worker credential");
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        guard(&transaction, &self.owner).await?;
        ensure!(
            transaction
                .query_opt("SELECT id FROM workers WHERE id=$1 FOR UPDATE", &[&worker])
                .await?
                .is_some(),
            "invalid worker credential"
        );
        let credentials = transaction.query("SELECT id,token_hash,credential_kind FROM worker_credentials WHERE worker_id=$1 AND revoked_at IS NULL AND consumed_at IS NULL AND (expires_at IS NULL OR expires_at>now()) FOR UPDATE", &[&worker]).await?;
        let hash = protocol::token_hash(token);
        let credential = credentials
            .iter()
            .find(|row| {
                crate::auth::constant_time_eq(hash.as_bytes(), row.get::<_, &str>(1).as_bytes())
            })
            .ok_or_else(|| anyhow::anyhow!("invalid worker credential"))?;
        let mut credential_id: String = credential.get(0);
        let reconnect_token = if credential.get::<_, &str>(2) == "enrollment" {
            transaction
                .execute(
                    "UPDATE worker_credentials SET consumed_at=now() WHERE id=$1",
                    &[&credential_id],
                )
                .await?;
            let token = protocol::identifier();
            credential_id = protocol::identifier();
            transaction.execute("INSERT INTO worker_credentials(id,worker_id,token_hash,token_prefix,credential_kind) VALUES($1,$2,$3,$4,'session')", &[&credential_id,&worker,&protocol::token_hash(&token),&&token[..8]]).await?;
            Some(token)
        } else {
            None
        };
        transaction
            .execute(
                "UPDATE worker_credentials SET last_used_at=now() WHERE id=$1",
                &[&credential_id],
            )
            .await?;
        transaction.execute("UPDATE worker_sessions SET status='fenced',disconnected_at=now() WHERE worker_id=$1 AND status='active'", &[&worker]).await?;
        let session_id = protocol::identifier();
        transaction.execute("INSERT INTO worker_sessions(session_id,worker_id,status,master_id,credential_id) VALUES($1,$2,'active',$3,$4)", &[&session_id,&worker,&self.owner,&credential_id]).await?;
        transaction.execute("UPDATE workers SET active_session_id=$2,status='offline',runtime_healthy=false,last_heartbeat_at=now() WHERE id=$1", &[&worker,&session_id]).await?;
        transaction
            .execute(
                "UPDATE worker_models SET is_loaded=false WHERE worker_id=$1",
                &[&worker],
            )
            .await?;
        self.fence_transport(worker);
        transaction.commit().await?;
        Ok(WorkerAuth {
            session_id,
            reconnect_token,
        })
    }

    pub(crate) async fn attach_transport(
        &self,
        worker: &str,
        session: &str,
        sender: tokio::sync::mpsc::Sender<Value>,
    ) -> Result<()> {
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        guard(&transaction, &self.owner).await?;
        session_guard(&transaction, &self.owner, worker, session, false).await?;
        self.transports
            .insert(worker.to_owned(), (session.to_owned(), sender));
        transaction.commit().await?;
        Ok(())
    }

    pub async fn register(&self, worker: &str, session: &str, data: &Value) -> Result<Value> {
        let command_profiles: Vec<crate::worker::command_config::CommandInventory> =
            serde_json::from_value(data.get("command_profiles").cloned().unwrap_or(json!([])))?;
        ensure!(command_profiles.len() <= 128, "Excessive command inventory");
        let mut command_ids = std::collections::HashSet::new();
        for profile in &command_profiles {
            profile.validate()?;
            ensure!(
                command_ids.insert(&profile.id),
                "Duplicate command inventory"
            );
        }
        let telemetry = super::dashboard::telemetry(data)?;
        let hostname = super::dashboard::identity(data, "hostname")?;
        let os_info = super::dashboard::identity(data, "os_info")?;
        let models = data["models"]
            .as_array()
            .filter(|models| models.len() <= 128)
            .ok_or_else(|| anyhow::anyhow!("invalid inventory"))?;
        let total = metric(data, "vram_total_mb", 1_048_576)?;
        let free = metric(data, "vram_free_mb", total)?;
        let disk = metric(data, "disk_free_bytes", i64::MAX)?;
        let capacity = data["capacity"]
            .as_i64()
            .filter(|number| (1..=64).contains(number))
            .ok_or_else(|| anyhow::anyhow!("invalid capacity"))? as i32;
        let healthy = data["runtime_healthy"].as_bool().unwrap_or(false);
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        guard(&transaction, &self.owner).await?;
        session_guard(&transaction, &self.owner, worker, session, false).await?;
        let lan_sync = data.get("lan_sync").cloned().unwrap_or(Value::Null);
        let storage_roots = data.get("storage_roots").cloned().unwrap_or(json!({}));
        ensure!(storage_roots.as_object().is_some_and(|roots| roots.len() <= 32) && storage_roots.to_string().len() <= 16000, "Invalid storage inventory");
        transaction.execute("UPDATE workers SET capabilities_json=capabilities_json||jsonb_build_object('command_profiles',$2::text::jsonb,'command_profiles_session',$3::text,'lan_sync',$4::text::jsonb,'storage_roots',$5::text::jsonb) WHERE id=$1", &[&worker,&serde_json::to_string(&command_profiles)?,&session,&lan_sync.to_string(),&storage_roots.to_string()]).await?;
        transaction
            .execute(
                "UPDATE worker_models SET verified_at=NULL,is_loaded=false WHERE worker_id=$1",
                &[&worker],
            )
            .await?;
        transaction.execute("UPDATE deployment_targets t SET status='CANCELLED',updated_at=now() FROM deployments d WHERE t.deployment_id=d.id AND d.status='CANCELLED' AND t.worker_id=$1 AND t.status='RUNNING' AND t.session_id IS DISTINCT FROM $2",&[&worker,&session]).await?;
        for model in models {
            ensure!(model["verified"] == true, "unverified inventory entry");
            let model_id = string(model, "model_id")?;
            let version = string(model, "version")?;
            let hash = string(model, "manifest_sha256")?;
            let runtime = string(model, "runtime_version")?;
            let approved = transaction.query_opt("SELECT workload,runtime,manifest_json::text FROM model_versions WHERE model_id=$1 AND version=$2 AND manifest_sha256=$3 AND runtime_version=$4 AND NOT deprecated", &[&model_id,&version,&hash,&runtime]).await?.context("unknown or unverified model version")?;
            if approved.get::<_, &str>(0) == "embedding" {
                ensure!(
                    ["llama.cpp", "openai-compatible"].contains(&approved.get::<_, &str>(1))
                        && model["workload"] == "embedding",
                    "Unsupported embedding inventory profile"
                );
            }
            let manifest: Value = serde_json::from_str(approved.get(2))?;
            let endpoint = approved.get::<_, &str>(1) == "openai-compatible";
            let resource_class = if endpoint { "endpoint" } else { "gpu" };
            let metadata = if endpoint {
                let metadata: super::signing::EndpointMetadata =
                    serde_json::from_value(manifest["endpoint_profile"].clone())?;
                metadata.validate()?;
                ensure!(
                    capacity == 1
                        && model["runtime"] == "openai-compatible"
                        && model["resource_class"] == "endpoint"
                        && model["workload"] == approved.get::<_, &str>(0)
                        && model["endpoint_profile"] == manifest["endpoint_profile"]
                        && model["capabilities"] == manifest["endpoint_profile"]["capabilities"],
                    "Endpoint inventory must match the locally pinned signed catalogue profile and single slot"
                );
                Some(manifest["endpoint_profile"].to_string())
            } else {
                ensure!(
                    model
                        .get("resource_class")
                        .is_none_or(|value| value == "gpu")
                        && model.get("endpoint_profile").is_none(),
                    "GPU inventory cannot claim endpoint capacity"
                );
                None
            };
            let loaded = false;
            let state = if model
                .get("active")
                .map(|active| active.as_bool().context("Invalid active inventory flag"))
                .transpose()?
                .unwrap_or(true)
            {
                "active"
            } else {
                "installed"
            };
            transaction.execute("INSERT INTO worker_models(worker_id,model_id,version,state,is_loaded,verified_at,resource_class,endpoint_profile) VALUES($1,$2,$3,$4,$5,now(),$6,$7::text::jsonb) ON CONFLICT(worker_id,model_id,version) DO UPDATE SET state=$4,is_loaded=$5,verified_at=now(),resource_class=$6,endpoint_profile=$7::text::jsonb", &[&worker,&model_id,&version,&state,&loaded,&resource_class,&metadata]).await?;
        }
        transaction
            .execute(
                "UPDATE worker_sessions SET registered=true WHERE session_id=$1",
                &[&session],
            )
            .await?;
        transaction.execute("UPDATE workers SET vram_total_mb=$2,vram_free_mb=$3,disk_free_bytes=$4,capacity=$5,runtime_healthy=$6,status='online',last_heartbeat_at=now() WHERE id=$1", &[&worker,&total,&free,&disk,&capacity,&healthy]).await?;
        persist_telemetry(&transaction, worker, hostname, os_info, telemetry.as_ref()).await?;
        let attempts = transaction.query("SELECT json_build_object('job_id',a.job_id,'attempt_id',a.attempt_id,'lease_id',l.lease_id,'action',CASE WHEN j.cancel_requested THEN 'cancel' ELSE 'continue' END,'seq',a.seq_high_water)::text FROM job_attempts a JOIN resource_leases l USING(attempt_id) JOIN jobs j ON j.id=a.job_id WHERE a.worker_id=$1 AND a.session_id=$2 AND a.status IN ('RESERVED','RUNNING') AND l.released_at IS NULL AND l.expires_at>now()", &[&worker,&session]).await?;
        let attempts = attempts.iter().map(row_json).collect::<Result<Vec<_>>>()?;
        transaction.commit().await?;
        Ok(protocol::envelope(
            "RECONCILE",
            session,
            json!({"attempts":attempts,"unknown_attempt_action":"cancel","journal":data.get("active_attempts").cloned().unwrap_or(json!([]))}),
        ))
    }

    pub async fn heartbeat(&self, worker: &str, session: &str, data: &Value) -> Result<Value> {
        let telemetry = super::dashboard::telemetry(data)?;
        let hostname = super::dashboard::identity(data, "hostname")?;
        let os_info = super::dashboard::identity(data, "os_info")?;
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        guard(&transaction, &self.owner).await?;
        session_guard(&transaction, &self.owner, worker, session, true).await?;
        let free = data
            .get("vram_free_mb")
            .map(|_| metric(data, "vram_free_mb", 1_048_576))
            .transpose()?;
        let disk = data
            .get("disk_free_bytes")
            .map(|_| metric(data, "disk_free_bytes", i64::MAX))
            .transpose()?;
        let healthy = data
            .get("runtime_healthy")
            .map(|value| value.as_bool().unwrap_or(false));
        let loaded = data.get("loaded_models").cloned().unwrap_or(json!([]));
        let loaded = loaded
            .as_array()
            .filter(|models| models.len() <= 1)
            .ok_or_else(|| anyhow::anyhow!("invalid loaded inventory"))?;
        ensure!(
            healthy == Some(true) || loaded.is_empty(),
            "unhealthy loaded inventory"
        );
        transaction
            .execute(
                "UPDATE worker_models SET is_loaded=false WHERE worker_id=$1",
                &[&worker],
            )
            .await?;
        for model in loaded {
            ensure!(
                model["verified"] == true && model["is_loaded"] == true,
                "unverified loaded inventory"
            );
            let model_id = string(model, "model_id")?;
            let version = string(model, "version")?;
            let hash = string(model, "manifest_sha256")?;
            let runtime = string(model, "runtime_version")?;
            ensure!(transaction.execute("UPDATE worker_models m SET is_loaded=true FROM model_versions v WHERE m.worker_id=$1 AND m.model_id=$2 AND m.version=$3 AND m.state='active' AND m.verified_at IS NOT NULL AND v.model_id=m.model_id AND v.version=m.version AND v.manifest_sha256=$4 AND v.runtime_version=$5 AND NOT v.deprecated", &[&worker,&model_id,&version,&hash,&runtime]).await? == 1, "unknown or unverified loaded inventory");
        }
        transaction.execute("UPDATE workers SET last_heartbeat_at=now(),vram_free_mb=LEAST(vram_total_mb,COALESCE($2,vram_free_mb)),disk_free_bytes=COALESCE($3,disk_free_bytes),runtime_healthy=COALESCE($4,runtime_healthy),updated_at=now() WHERE id=$1", &[&worker,&free,&disk,&healthy]).await?;
        persist_telemetry(&transaction, worker, hostname, os_info, telemetry.as_ref()).await?;
        let leases = transaction.query("UPDATE resource_leases l SET expires_at=LEAST(j.deadline_at,now()+interval '20 seconds') FROM job_attempts a,jobs j WHERE a.attempt_id=l.attempt_id AND j.id=a.job_id AND a.session_id=$1 AND a.status IN ('RESERVED','RUNNING') AND j.status IN ('RESERVED','RUNNING') AND NOT j.cancel_requested AND l.released_at IS NULL AND l.expires_at>now() RETURNING json_build_object('lease_id',l.lease_id,'attempt_id',l.attempt_id,'expires_at',l.expires_at)::text", &[&session]).await?;
        let leases = leases.iter().map(row_json).collect::<Result<Vec<_>>>()?;
        transaction.commit().await?;
        Ok(protocol::envelope(
            "LEASE_RENEW",
            session,
            json!({"leases":leases}),
        ))
    }

    pub async fn disconnect(&self, worker: &str, session: &str) -> Result<()> {
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        guard(&transaction, &self.owner).await?;
        transaction.execute("UPDATE worker_sessions SET status='disconnected',disconnected_at=now() WHERE session_id=$1 AND worker_id=$2 AND master_id=$3 AND status='active'", &[&session,&worker,&self.owner]).await?;
        transaction.execute("UPDATE worker_models SET is_loaded=false WHERE worker_id=$1 AND EXISTS(SELECT 1 FROM workers WHERE id=$1 AND active_session_id=$2)", &[&worker,&session]).await?;
        transaction.execute("UPDATE workers SET status='disconnected',runtime_healthy=false,active_session_id=NULL WHERE id=$1 AND active_session_id=$2", &[&worker,&session]).await?;
        transaction.commit().await?;
        Ok(())
    }
}

async fn persist_telemetry(
    transaction: &Transaction<'_>,
    worker: &str,
    hostname: Option<&str>,
    os_info: Option<&str>,
    telemetry: Option<&Value>,
) -> Result<()> {
    let gpu = telemetry
        .and_then(|telemetry| telemetry["gpus"].as_array())
        .and_then(|gpus| gpus.first())
        .and_then(|gpu| gpu["name"].as_str());
    let snapshot = telemetry.map(Value::to_string);
    transaction.execute("UPDATE workers SET hostname=COALESCE($2,hostname),os_info=COALESCE($3,os_info),gpu_model=CASE WHEN $4::text IS NOT NULL THEN $5 ELSE gpu_model END,capabilities_json=CASE WHEN $4::text IS NULL THEN capabilities_json ELSE capabilities_json||jsonb_build_object('telemetry',$4::text::jsonb,'telemetry_observed_at',now()) END,updated_at=now() WHERE id=$1", &[&worker,&hostname,&os_info,&snapshot,&gpu]).await?;
    Ok(())
}

async fn revoke_in(transaction: &Transaction<'_>, worker: &str) -> Result<()> {
    transaction
        .execute(
            "UPDATE worker_models SET is_loaded=false WHERE worker_id=$1",
            &[&worker],
        )
        .await?;
    transaction.execute("UPDATE worker_credentials SET revoked_at=now() WHERE worker_id=$1 AND revoked_at IS NULL", &[&worker]).await?;
    transaction.execute("UPDATE worker_sessions SET status='fenced',disconnected_at=now() WHERE worker_id=$1 AND status='active'", &[&worker]).await?;
    transaction
        .execute(
            "UPDATE workers SET status='offline',runtime_healthy=false,active_session_id=NULL WHERE id=$1",
            &[&worker],
        )
        .await?;
    Ok(())
}

pub(crate) async fn session_guard(
    transaction: &Transaction<'_>,
    owner: &str,
    worker: &str,
    session: &str,
    registered: bool,
) -> Result<()> {
    ensure!(transaction.query_opt("SELECT s.session_id FROM worker_sessions s JOIN workers w ON w.id=s.worker_id JOIN worker_credentials c ON c.id=s.credential_id WHERE s.session_id=$1 AND s.worker_id=$2 AND s.master_id=$3 AND s.status='active' AND w.active_session_id=s.session_id AND (NOT $4 OR (s.registered AND w.last_heartbeat_at>now()-interval '20 seconds')) AND c.revoked_at IS NULL FOR UPDATE OF s,w", &[&session,&worker,&owner,&registered]).await?.is_some(), "worker session fenced");
    Ok(())
}

fn string<'a>(data: &'a Value, name: &str) -> Result<&'a str> {
    data[name]
        .as_str()
        .filter(|text| !text.is_empty() && text.len() <= 256)
        .ok_or_else(|| anyhow::anyhow!("invalid {name}"))
}
fn metric(data: &Value, name: &str, max: i64) -> Result<i64> {
    data[name]
        .as_i64()
        .filter(|value| *value >= 0 && *value <= max)
        .ok_or_else(|| anyhow::anyhow!("invalid {name}"))
}

impl Cluster {
    pub async fn submit(&self, actor: &str, key: Option<&str>, request: &Value) -> Result<Value> {
        self.submit_guarded(actor, key, request, None, true).await
    }

    pub(crate) async fn submit_guarded(
        &self,
        actor: &str,
        key: Option<&str>,
        request: &Value,
        api_key: Option<&crate::db::ApiKey>,
        media_ready: bool,
    ) -> Result<Value> {
        ensure!(request.to_string().len() <= 131_072, "request too large");
        let model = string(request, "model_id")?;
        let version = string(request, "model_version")?;
        let workload = string(request, "workload")?;
        ensure!(
            ["text", "image", "video", "embedding", "audio"].contains(&workload),
            "invalid workload"
        );
        ensure!(request.get("input").is_some(), "missing input");
        if workload == "embedding" {
            super::embeddings::request(&request["input"])?;
        }
        if workload == "audio" {
            super::gateway_request::speech_request(&request["input"])?;
        }
        let seconds = request
            .get("deadline_seconds")
            .map(|value| {
                value
                    .as_i64()
                    .filter(|seconds| (1..=3600).contains(seconds))
                    .ok_or_else(|| anyhow::anyhow!("invalid deadline"))
            })
            .transpose()?
            .unwrap_or(300);
        ensure!(
            key.is_none_or(|key| !key.is_empty() && key.len() <= 128),
            "invalid idempotency key"
        );
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        guard(&transaction, &self.owner).await?;
        transaction
            .execute(
                "INSERT INTO users(id) VALUES($1) ON CONFLICT DO NOTHING",
                &[&actor],
            )
            .await?;
        let user = transaction
            .query_one(
                "SELECT status,quota_policy_json::text FROM users WHERE id=$1 FOR UPDATE",
                &[&actor],
            )
            .await?;
        ensure!(user.get::<_, &str>(0) == "active", "user disabled");
        let policy: Value = serde_json::from_str(user.get(1))?;
        if let Some(key) = key {
            if let Some(row) = transaction.query_opt("SELECT row_to_json(j)::text FROM jobs j WHERE user_id=$1 AND idempotency_key=$2", &[&actor,&key]).await? { let job=row_json(&row)?; ensure!(job["request_json"]==*request,"idempotency conflict"); return Ok(job); }
        }
        if let Some(api_key) = api_key {
            transaction
                .execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended('forest-api-key:'||$1,0))",
                    &[&api_key.id],
                )
                .await?;
            if api_key.max_concurrent_requests > 0 {
                let active: i64 = transaction.query_one("SELECT count(*) FROM jobs WHERE api_key_id=$1 AND (status IN ('QUEUED','RESERVED','RUNNING','INTERRUPTED') OR EXISTS(SELECT 1 FROM job_attempts a JOIN resource_leases l USING(attempt_id) WHERE a.job_id=jobs.id AND l.released_at IS NULL AND l.expires_at>now()))", &[&api_key.id]).await?.get(0);
                ensure!(
                    active < api_key.max_concurrent_requests,
                    "API key concurrency quota exceeded"
                );
            }
        }
        let approved = transaction.query_opt("SELECT manifest_json::text,min_vram_mb,runtime,workload FROM model_versions WHERE model_id=$1 AND version=$2 AND NOT deprecated", &[&model,&version]).await?.ok_or_else(|| anyhow::anyhow!("model/version unavailable"))?;
        if approved.get::<_, &str>(2) != "openai-compatible"
            && approved.get::<_, &str>(3) != workload
        {
            return Err(UnsupportedWorkload.into());
        }
        if workload == "embedding" {
            ensure!(
                ["llama.cpp", "openai-compatible"].contains(&approved.get::<_, &str>(2)),
                "Unsupported embedding runtime"
            );
        }
        let manifest: Value = serde_json::from_str(approved.get(0))?;
        super::scheduler::execution_vram(&manifest, approved.get(1))?;
        if approved.get::<_, &str>(2) == "openai-compatible" {
            let profile: super::signing::EndpointMetadata =
                serde_json::from_value(manifest["endpoint_profile"].clone())?;
            profile.validate()?;
            crate::worker::endpoint_config::validate_request(workload, &request["input"])?;
            if !(manifest["runtime"] == "openai-compatible"
                && profile.supports(workload)
                && (request["input"]["stream"] != true
                    || profile
                        .capabilities
                        .iter()
                        .any(|value| value == "chat-stream")))
            {
                return Err(UnsupportedWorkload.into());
            }
        }
        // Reject incompatible models first, but never queue paid media work
        // when its approved delivery storage is unavailable.
        if matches!(workload, "image" | "video" | "audio") && !media_ready {
            return Err(MediaStorageUnavailable.into());
        }
        super::quotas::admit(&transaction, actor, &policy, request).await?;
        let id = protocol::identifier();
        let api_key_id = api_key.map(|key| key.id.as_str());
        // A lost generation response has an unknown provider outcome; never duplicate a paid mutation.
        let max_attempts: i32 = if approved.get::<_, &str>(2) == "openai-compatible"
            && matches!(workload, "image" | "video" | "audio")
        {
            1
        } else {
            3
        };
        transaction.execute("INSERT INTO jobs(id,user_id,idempotency_key,workload,model_id,model_version,request_json,deadline_at,api_key_id,max_attempts) VALUES($1,$2,$3,$4,$5,$6,$7::text::jsonb,now()+$8::bigint*interval '1 second',$9,$10)", &[&id,&actor,&key,&workload,&model,&version,&request.to_string(),&seconds,&api_key_id,&max_attempts]).await?;
        event(
            &transaction,
            &id,
            None,
            0,
            "status",
            json!({"status":"QUEUED"}),
        )
        .await?;
        audit(&transaction, actor, &id, "job.submit").await?;
        let job = row_json(
            &transaction
                .query_one(
                    "SELECT row_to_json(j)::text FROM jobs j WHERE id=$1",
                    &[&id],
                )
                .await?,
        )?;
        transaction.commit().await?;
        let _ = self.events_tx.send(());
        Ok(job)
    }

    pub async fn job(&self, actor: &str, id: &str) -> Result<Value> {
        let connection = self.pool()?.acquire().await?;
        let row = connection
            .client()
            .query_opt(
                "SELECT row_to_json(j)::text FROM jobs j WHERE id=$1 AND EXISTS(SELECT 1 FROM users u WHERE u.id=$2 AND u.status='active') AND (user_id=$2 OR EXISTS(SELECT 1 FROM user_roles ur JOIN roles r ON r.id=ur.role_id WHERE ur.user_id=$2 AND r.name='admin'))",
                &[&id, &actor],
            )
            .await?
            .ok_or_else(|| anyhow::anyhow!("job not found"))?;
        let mut job = row_json(&row)?;
        drop(connection);
        job["attempts"] = json!(self.job_attempts(id).await?);
        Ok(job)
    }

    pub async fn jobs(&self, actor: &str) -> Result<Vec<Value>> {
        let connection = self.pool()?.acquire().await?;
        connection.client().query("SELECT row_to_json(j)::text FROM jobs j WHERE EXISTS(SELECT 1 FROM users u WHERE u.id=$1 AND u.status='active') AND (user_id=$1 OR EXISTS(SELECT 1 FROM user_roles ur JOIN roles r ON r.id=ur.role_id WHERE ur.user_id=$1 AND r.name='admin')) ORDER BY created_at DESC LIMIT 100", &[&actor]).await?.iter().map(row_json).collect()
    }

    pub async fn workers(&self, id: Option<&str>) -> Result<Vec<Value>> {
        let connection = self.pool()?.acquire().await?;
        connection.client().query(r#"
            WITH fleet AS (
                SELECT w.*, COALESCE(w.status='online'
                    AND w.last_heartbeat_at>now()-interval '20 seconds'
                    AND w.last_heartbeat_at<=now()
                    AND EXISTS(SELECT 1 FROM worker_sessions s
                        JOIN worker_credentials c ON c.id=s.credential_id AND c.worker_id=s.worker_id
                        JOIN cluster_master master ON master.singleton AND master.owner_id=s.master_id
                        WHERE s.session_id=w.active_session_id AND s.worker_id=w.id
                        AND s.master_id=$2 AND s.status='active' AND s.registered
                        AND c.revoked_at IS NULL AND (c.expires_at IS NULL OR c.expires_at>now())
                        AND master.renewed_at>now()-interval '20 seconds'),false) AS connected
                FROM workers w WHERE ($1::text IS NULL OR w.id=$1)
            )
            SELECT ((to_jsonb(w)-'connected')||jsonb_build_object(
                'connected',w.connected,'telemetry_current',w.connected,
                'status',CASE WHEN w.connected THEN 'online' ELSE 'offline' END,
                'runtime_healthy',w.connected AND w.runtime_healthy,
                'active_session_id',CASE WHEN w.connected THEN w.active_session_id END,
                'inventory',COALESCE((SELECT jsonb_agg((to_jsonb(m)-'last_error')||jsonb_build_object(
                    'is_loaded',w.connected AND w.runtime_healthy AND m.is_loaded,
                    'state',CASE WHEN NOT w.connected AND m.state='active' THEN 'installed' ELSE m.state END)
                    ORDER BY m.model_id,m.version) FROM worker_models m
                    WHERE m.worker_id=w.id AND m.verified_at IS NOT NULL),'[]'::jsonb),
                'active_jobs',CASE WHEN w.connected THEN COALESCE((SELECT jsonb_agg(jsonb_build_object(
                    'job_id',a.job_id,'attempt_id',a.attempt_id,'status',a.status,
                    'model_id',j.model_id,'model_version',j.model_version,'expires_at',l.expires_at,
                    'slots_reserved',l.slots_reserved,'vram_mb_reserved',l.vram_mb_reserved) ORDER BY a.job_id)
                    FROM job_attempts a JOIN jobs j ON j.id=a.job_id JOIN resource_leases l USING(attempt_id)
                    WHERE a.worker_id=w.id AND a.session_id=w.active_session_id AND a.status IN ('RESERVED','RUNNING')
                    AND l.released_at IS NULL AND l.expires_at>now()),'[]'::jsonb) ELSE '[]'::jsonb END
            ))::text FROM fleet w ORDER BY w.id
        "#, &[&id,&self.owner]).await?.iter().map(row_json).collect()
    }

    pub async fn events(&self, job: &str, after: i64) -> Result<Vec<Value>> {
        ensure!(after >= 0, "invalid event cursor");
        let connection = self.pool()?.acquire().await?;
        connection.client().query("SELECT row_to_json(e)::text FROM job_events e WHERE job_id=$1 AND id>$2 ORDER BY id LIMIT 256", &[&job,&after]).await?.iter().map(row_json).collect()
    }

    pub async fn cancel(&self, actor: &str, id: &str) -> Result<Value> {
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        guard(&transaction, &self.owner).await?;
        let row = transaction
            .query_opt(
                "SELECT status FROM jobs WHERE id=$1 AND EXISTS(SELECT 1 FROM users u WHERE u.id=$2 AND u.status='active') AND (user_id=$2 OR EXISTS(SELECT 1 FROM user_roles ur JOIN roles r ON r.id=ur.role_id WHERE ur.user_id=$2 AND r.name='admin')) FOR UPDATE",
                &[&id, &actor],
            )
            .await?
            .ok_or_else(|| anyhow::anyhow!("job not found"))?;
        if ["QUEUED", "RESERVED", "RUNNING", "INTERRUPTED"].contains(&row.get::<_, &str>(0)) {
            transaction.execute("UPDATE jobs SET cancel_requested=true,status='CANCELLED',completed_at=now() WHERE id=$1", &[&id]).await?;
            event(
                &transaction,
                id,
                None,
                0,
                "status",
                json!({"status":"CANCELLED"}),
            )
            .await?;
            audit(&transaction, actor, id, "job.cancel").await?;
        }
        let assignments=transaction.query("SELECT a.worker_id,a.session_id,a.attempt_id,l.lease_id FROM job_attempts a JOIN resource_leases l USING(attempt_id) WHERE a.job_id=$1 AND l.released_at IS NULL", &[&id]).await?;
        transaction.commit().await?;
        for row in assignments {
            let session: &str = row.get(1);
            self.send(row.get(0),session,protocol::envelope("JOB_CANCEL",session,json!({"job_id":id,"attempt_id":row.get::<_,&str>(2),"lease_id":row.get::<_,&str>(3)}))).await;
        }
        let _ = self.events_tx.send(());
        self.job(actor, id).await
    }

    pub async fn apply_frame(&self, worker: &str, frame: &Frame) -> Result<bool> {
        super::dashboard::timing(&frame.data)?;
        let job = frame.field("job_id")?;
        let attempt = frame.field("attempt_id")?;
        let lease = frame.field("lease_id")?;
        let seq = frame.data["seq"]
            .as_i64()
            .filter(|seq| *seq > 0)
            .ok_or_else(|| anyhow::anyhow!("invalid seq"))?;
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        guard(&transaction, &self.owner).await?;
        let job_row = transaction
            .query_opt(
                "SELECT status,cancel_requested,deadline_at>now(),model_id,model_version,workload,request_json::text FROM jobs WHERE id=$1 FOR UPDATE",
                &[&job],
            )
            .await?
            .ok_or_else(|| anyhow::anyhow!("job not found"))?;
        session_guard(&transaction, &self.owner, worker, &frame.session_id, true).await?;
        let row=transaction.query_opt("SELECT a.status,a.seq_high_water FROM job_attempts a JOIN resource_leases l USING(attempt_id) WHERE a.attempt_id=$1 AND a.job_id=$2 AND a.worker_id=$3 AND a.session_id=$4 AND l.lease_id=$5 AND l.released_at IS NULL AND l.expires_at>now() FOR UPDATE OF a,l", &[&attempt,&job,&worker,&frame.session_id,&lease]).await?.ok_or_else(||anyhow::anyhow!("attempt or lease fenced"))?;
        let high: i64 = row.get(1);
        if seq <= high {
            return Ok(false);
        }
        ensure!(seq == high + 1, "out of order sequence");
        ensure!(
            ["RESERVED", "RUNNING"].contains(&row.get::<_, &str>(0)),
            "attempt terminal"
        );
        let cancelled: bool = job_row.get(1);
        if cancelled {
            ensure!(
                frame.kind == "JOB_FAILED" && frame.data["cancelled"] == true,
                "cancellation acknowledgement required"
            );
        } else {
            ensure!(
                job_row.get::<_, bool>(2)
                    && ["RESERVED", "RUNNING"].contains(&job_row.get::<_, &str>(0)),
                "late frame"
            );
        }
        let (kind, status) = match frame.kind.as_str() {
            "JOB_ACCEPT" => {
                ensure!(row.get::<_, &str>(0) == "RESERVED", "already accepted");
                ("status", Some("RUNNING"))
            }
            "TOKEN_BATCH" => {
                ensure!(
                    job_row.get::<_, &str>(5) == "text",
                    "only text jobs can use token batches"
                );
                ensure!(
                    row.get::<_, &str>(0) == "RUNNING" && frame.data["tokens"].is_array(),
                    "invalid token batch"
                );
                ("token", None)
            }
            "JOB_PROGRESS" => {
                ensure!(row.get::<_, &str>(0) == "RUNNING", "attempt not running");
                if matches!(job_row.get::<_, &str>(5), "image" | "video" | "audio") {
                    ensure!(
                        frame
                            .data
                            .as_object()
                            .is_some_and(|object| object.keys().all(|key| [
                                "job_id",
                                "attempt_id",
                                "lease_id",
                                "seq",
                                "stage",
                                "progress"
                            ]
                            .contains(&key.as_str())))
                            && frame.data["stage"]
                                .as_str()
                                .is_some_and(|stage| stage.len() <= 64)
                            && frame.data["progress"]
                                .as_u64()
                                .is_some_and(|pct| pct <= 100),
                        "invalid media progress metadata"
                    );
                }
                ("progress", None)
            }
            "JOB_COMPLETE" => {
                ensure!(row.get::<_, &str>(0) == "RUNNING", "attempt not running");
                ("complete", Some("SUCCEEDED"))
            }
            "JOB_FAILED" if cancelled => ("status", Some("CANCELLED")),
            "JOB_FAILED" | "JOB_REJECT" => ("status", Some("INTERRUPTED")),
            _ => bail!("unexpected job frame"),
        };
        transaction
            .execute(
                "UPDATE job_attempts SET seq_high_water=$2 WHERE attempt_id=$1",
                &[&attempt, &seq],
            )
            .await?;
        let mut payload = frame.data.clone();
        if frame.kind == "TOKEN_BATCH" {
            payload["_observed_text"] = json!(
                frame.data["tokens"]
                    .as_array()
                    .is_some_and(|tokens| tokens.iter().any(protocol::has_output))
            );
        }
        if frame.kind == "JOB_COMPLETE" {
            let mut result = frame.data.get("result").cloned().unwrap_or(Value::Null);
            if job_row.get::<_, &str>(5) == "embedding" {
                let request: Value = serde_json::from_str(job_row.get(6))?;
                let model = format!(
                    "cluster/{}@{}",
                    job_row.get::<_, &str>(3),
                    job_row.get::<_, &str>(4)
                );
                result = super::embeddings::result(&result, &request["input"], &model)?;
            }
            super::media::settle_job_media(
                &transaction,
                job,
                attempt,
                worker,
                &frame.session_id,
                job_row.get(5),
                &mut result,
            )
            .await?;
            payload["result"] = result;
        }
        if let Some(status) = status {
            payload["status"] = json!(status);
        }
        event(&transaction, job, Some(attempt), seq, kind, payload.clone()).await?;
        if let Some(status) = status {
            transaction.execute("UPDATE job_attempts SET status=$2,started_at=COALESCE(started_at,now()),ended_at=CASE WHEN $2='RUNNING' THEN NULL ELSE now() END WHERE attempt_id=$1", &[&attempt,&status]).await?;
            transaction.execute("UPDATE jobs SET status=$2,started_at=COALESCE(started_at,now()),completed_at=CASE WHEN $2 IN ('SUCCEEDED','CANCELLED','FAILED') THEN now() ELSE NULL END,result_json=CASE WHEN $2='SUCCEEDED' THEN $3::text::jsonb ELSE result_json END WHERE id=$1", &[&job,&status,&payload.get("result").unwrap_or(&Value::Null).to_string()]).await?;
            if status != "RUNNING" {
                if frame.kind == "JOB_FAILED" {
                    transaction.execute("UPDATE media_upload_grants SET state='expired',expires_at=now() WHERE attempt_id=$1 AND state IN ('authorized','verified')", &[&attempt]).await?;
                    transaction
                        .execute(
                            "UPDATE worker_models SET is_loaded=false WHERE worker_id=$1",
                            &[&worker],
                        )
                        .await?;
                    transaction
                        .execute(
                            "UPDATE workers SET runtime_healthy=false WHERE id=$1",
                            &[&worker],
                        )
                        .await?;
                }
                transaction
                    .execute(
                        "UPDATE resource_leases SET released_at=now() WHERE lease_id=$1",
                        &[&lease],
                    )
                    .await?;
            }
        }
        if frame.kind == "JOB_FAILED" && !cancelled {
            // Classify only; worker error text can contain paths, prompts or tokens.
            let reason = frame.data["error"]
                .as_str()
                .or_else(|| frame.data["reason"].as_str())
                .unwrap_or_default()
                .to_ascii_lowercase();
            let category = if ["gpu", "cuda", "oom", "vram"]
                .iter()
                .any(|term| reason.contains(term))
            {
                "GPU job failure"
            } else if ["disk", "storage", "space"]
                .iter()
                .any(|term| reason.contains(term))
            {
                "disk job failure"
            } else {
                "worker runtime job failure"
            };
            super::alerts::enqueue(
                &transaction,
                "alert.runtime",
                &format!("runtime:{attempt}"),
                json!({"job_id":job,"worker_id":worker,"event":category}),
            )
            .await?;
        }
        transaction.commit().await?;
        if frame.kind == "JOB_COMPLETE" {
            if let Some(limiter) = &self.model_limiter {
                let usage = &frame.data["result"]["usage"];
                let tokens = usage["total_tokens"].as_u64().unwrap_or_else(|| {
                    usage["prompt_tokens"]
                        .as_u64()
                        .unwrap_or(0)
                        .saturating_add(usage["completion_tokens"].as_u64().unwrap_or(0))
                });
                limiter.record_model_tokens(
                    &format!(
                        "cluster/{}@{}",
                        job_row.get::<_, &str>(3),
                        job_row.get::<_, &str>(4)
                    ),
                    tokens,
                );
            }
        }
        let _ = self.events_tx.send(());
        Ok(true)
    }
}
