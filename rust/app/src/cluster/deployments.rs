use super::{
    Cluster,
    protocol::{self, Frame},
    signing::{self, Action, Operation, SignedManifest, SignedOperation, SourceGrant},
    store::{guard, row_json, session_guard},
};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashSet};
use tokio_postgres::Transaction;

fn batch_default() -> i32 {
    2
}
fn threshold_default() -> i32 {
    1
}
fn expiry_default() -> i64 {
    3600
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeploymentRequest {
    pub action: Action,
    #[serde(default)]
    pub workers: Vec<String>,
    #[serde(default)]
    pub lan_group: Option<String>,
    #[serde(default)]
    pub all: bool,
    #[serde(default)]
    pub model_id: Option<String>,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub canary_worker_id: Option<String>,
    #[serde(default = "batch_default")]
    pub batch_size: i32,
    #[serde(default = "threshold_default")]
    pub failure_threshold: i32,
    #[serde(default = "expiry_default")]
    pub expires_in: i64,
    #[serde(default)]
    pub sources: BTreeMap<String, SourceGrant>,
    #[serde(default)]
    pub pre_signed: Vec<SignedOperation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirmation: Option<String>,
}

impl Cluster {
    pub async fn reconcile_deployments(&self) -> Result<Vec<Value>> {
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        guard(&transaction, &self.owner).await?;
        transaction.execute("UPDATE deployment_targets t SET status='EXPIRED',updated_at=now() FROM deployments d WHERE d.id=t.deployment_id AND d.expires_at<=now() AND t.status IN ('PENDING','RUNNING')", &[]).await?;
        transaction.execute("UPDATE deployments SET status='EXPIRED' WHERE expires_at<=now() AND status IN ('PENDING','CANARY','RUNNING','PAUSED')", &[]).await?;
        transaction.execute("UPDATE deployment_targets SET status='FAILED',error_message='legacy unsigned operation rejected',updated_at=now() WHERE envelope_json IS NULL AND status IN ('PENDING','RUNNING')", &[]).await?;
        let deployments = transaction.query("SELECT id,status,canary_worker_id,batch_size,failure_threshold FROM deployments WHERE status IN ('PENDING','CANARY','RUNNING') ORDER BY created_at,id FOR UPDATE SKIP LOCKED", &[]).await?;
        let mut dispatches = Vec::new();
        for deployment in deployments {
            let id: &str = deployment.get(0);
            let state: &str = deployment.get(1);
            let canary: &str = deployment.get(2);
            let batch: i32 = deployment.get(3);
            let threshold: i32 = deployment.get(4);
            let Some(signer) = self.signing.as_deref() else {
                continue;
            };
            let counts = transaction.query_one("SELECT count(*) FILTER(WHERE status='FAILED'),count(*) FILTER(WHERE status='RUNNING'),count(*) FILTER(WHERE status IN ('PENDING','RUNNING')),bool_or(worker_id=$2 AND status='SUCCEEDED'),bool_or(worker_id=$2 AND status='FAILED') FROM deployment_targets WHERE deployment_id=$1", &[&id,&canary]).await?;
            let failed: i64 = counts.get(0);
            let running: i64 = counts.get(1);
            let pending: i64 = counts.get(2);
            let canary_ok: bool = counts.get::<_, Option<bool>>(3).unwrap_or(false);
            let canary_failed: bool = counts.get::<_, Option<bool>>(4).unwrap_or(false);
            if failed >= threshold as i64 || canary_failed {
                transaction
                    .execute("UPDATE deployments SET status='PAUSED' WHERE id=$1", &[&id])
                    .await?;
                lifecycle_audit(
                    &transaction,
                    "system",
                    id,
                    "deployment.pause",
                    "failure",
                    id,
                )
                .await?;
                continue;
            }
            if pending == 0 {
                transaction.execute("UPDATE deployments SET status=CASE WHEN $2 THEN 'FAILED' ELSE 'SUCCEEDED' END WHERE id=$1", &[&id,&(failed>0)]).await?;
                lifecycle_audit(
                    &transaction,
                    "system",
                    id,
                    "deployment.complete",
                    if failed > 0 { "failure" } else { "success" },
                    id,
                )
                .await?;
                continue;
            }
            if canary_ok && state != "RUNNING" {
                transaction
                    .execute(
                        "UPDATE deployments SET status='RUNNING' WHERE id=$1",
                        &[&id],
                    )
                    .await?;
            }
            let capacity = if canary_ok {
                (batch as i64 - running).max(0)
            } else {
                (1 - running).max(0)
            };
            let candidates = transaction.query("SELECT t.id,t.worker_id,t.operation_id,t.envelope_json::text,t.status,w.active_session_id FROM deployment_targets t JOIN workers w ON w.id=t.worker_id JOIN worker_sessions s ON s.session_id=w.active_session_id JOIN worker_credentials c ON c.id=s.credential_id WHERE t.deployment_id=$1 AND (t.worker_id=$2 OR $3) AND ((t.status='PENDING' AND $4::bigint>0) OR (t.status='RUNNING' AND (t.session_id IS DISTINCT FROM w.active_session_id OR t.sent_at<now()-interval '5 seconds'))) AND w.last_heartbeat_at>now()-interval '20 seconds' AND w.status='online' AND s.status='active' AND s.registered AND s.master_id=$5 AND c.revoked_at IS NULL AND NOT EXISTS(SELECT 1 FROM resource_leases l WHERE l.worker_id=w.id AND l.released_at IS NULL AND l.expires_at>now()) AND NOT EXISTS(SELECT 1 FROM deployment_targets other WHERE other.worker_id=w.id AND other.status='RUNNING' AND other.id<>t.id) ORDER BY t.worker_id FOR UPDATE OF t,w SKIP LOCKED", &[&id,&canary,&canary_ok,&capacity,&self.owner]).await?;
            let mut remaining = capacity;
            for candidate in candidates {
                let target: &str = candidate.get(0);
                let worker: &str = candidate.get(1);
                let operation_id: &str = candidate.get(2);
                let state: &str = candidate.get(4);
                let session: &str = candidate.get(5);
                if state == "PENDING" && remaining == 0 {
                    continue;
                }
                let signed: SignedOperation = serde_json::from_str(candidate.get(3))?;
                if signer.validate(&signed).is_err() {
                    transaction.execute("UPDATE deployment_targets SET status='FAILED',error_message='signed authorization expired or invalid',updated_at=now() WHERE id=$1", &[&target]).await?;
                    continue;
                }
                if state == "PENDING" {
                    remaining -= 1;
                }
                transaction.execute("UPDATE deployment_targets SET status='RUNNING',session_id=$2,sent_at=now(),updated_at=now() WHERE id=$1", &[&target,&session]).await?;
                if signed.operation.action.destructive() {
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
                }
                dispatches.push(protocol::envelope(
                    "MODEL_OPERATION",
                    session,
                    json!({"worker_id":worker,"operation_id":operation_id,"signed":signed}),
                ));
            }
        }
        transaction.commit().await?;
        Ok(dispatches)
    }

    pub async fn apply_operation_frame(&self, worker: &str, frame: &Frame) -> Result<bool> {
        ensure!(
            matches!(frame.kind.as_str(), "OP_PROGRESS" | "OP_RESULT"),
            "Invalid operation frame"
        );
        let operation = frame.field("operation_id")?;
        let sequence = frame.data["seq"]
            .as_i64()
            .filter(|seq| *seq > 0)
            .context("Invalid operation sequence")?;
        let stage = frame.data["stage"]
            .as_str()
            .context("Missing operation stage")?;
        ensure!(
            [
                "accepted",
                "downloading",
                "verified",
                "installed",
                "switching",
                "rolled_back",
                "complete",
                "failed",
                "status",
                "drained",
                "resumed",
                "restarting"
            ]
            .contains(&stage),
            "Invalid operation stage"
        );
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        guard(&transaction, &self.owner).await?;
        let target = transaction.query_opt("SELECT t.seq_high_water,t.status,t.deployment_id,t.session_id,d.action FROM deployment_targets t JOIN deployments d ON d.id=t.deployment_id WHERE t.operation_id=$1 AND t.worker_id=$2 FOR UPDATE OF t,d", &[&operation,&worker]).await?.context("Operation target not found")?;
        session_guard(&transaction, &self.owner, worker, &frame.session_id, true).await?;
        ensure!(
            target.get::<_, Option<String>>(3).as_deref() == Some(&frame.session_id),
            "Operation session fenced"
        );
        let previous: i64 = target.get(0);
        if sequence <= previous {
            return Ok(false);
        }
        ensure!(
            sequence == previous + 1 && target.get::<_, &str>(1) == "RUNNING",
            "Operation sequence or state fenced"
        );
        let bytes = frame
            .data
            .get("bytes_downloaded")
            .map(|bytes| {
                bytes
                    .as_i64()
                    .filter(|bytes| *bytes >= 0 && *bytes <= signing::MAX_PACKAGE_BYTES as i64)
                    .context("Invalid operation bytes")
            })
            .transpose()?;
        let total = frame
            .data
            .get("total_bytes")
            .map(|bytes| {
                bytes
                    .as_i64()
                    .filter(|bytes| *bytes >= 0 && *bytes <= signing::MAX_PACKAGE_BYTES as i64)
                    .context("Invalid operation total")
            })
            .transpose()?;
        ensure!(
            bytes.zip(total).is_none_or(|(bytes, total)| bytes <= total),
            "Invalid operation progress"
        );
        let success = if frame.kind == "OP_RESULT" {
            Some(
                frame.data["success"]
                    .as_bool()
                    .context("Missing operation result")?,
            )
        } else {
            None
        };
        let payload = json!({"operation_id":operation,"seq":sequence,"stage":stage,"bytes_downloaded":bytes,"total_bytes":total,"success":success,"error_code":if success==Some(false) {Some("operation_failed")} else {None}});
        transaction.execute("INSERT INTO operation_events(operation_id,worker_id,seq,stage,payload_json) VALUES($1,$2,$3,$4,$5::text::jsonb)", &[&operation,&worker,&sequence,&stage,&payload.to_string()]).await?;
        transaction.execute("UPDATE deployment_targets SET seq_high_water=$2,status=CASE WHEN $3::boolean IS NULL THEN status WHEN $3 THEN 'SUCCEEDED' ELSE 'FAILED' END,bytes_downloaded=COALESCE($4,bytes_downloaded),total_bytes=COALESCE($5,total_bytes),error_message=CASE WHEN $3=false THEN 'operation_failed' ELSE error_message END,updated_at=now() WHERE operation_id=$1", &[&operation,&sequence,&success,&bytes,&total]).await?;
        let deployment: &str = target.get(2);
        if let Some(success) = success {
            let action: &str = target.get(4);
            if success && ["DRAIN", "RESUME"].contains(&action) {
                transaction
                    .execute(
                        "UPDATE workers SET drained=$2 WHERE id=$1",
                        &[&worker, &(action == "DRAIN")],
                    )
                    .await?;
            }
            lifecycle_audit(
                &transaction,
                &format!("worker:{worker}"),
                operation,
                "operation.complete",
                if success { "success" } else { "failure" },
                deployment,
            )
            .await?;
        }
        transaction.commit().await?;
        let _ = self.events_tx.send(());
        Ok(true)
    }
}

impl DeploymentRequest {
    fn validate(&self) -> Result<()> {
        ensure!(
            (1..=14).contains(&self.batch_size)
                && (1..=14).contains(&self.failure_threshold)
                && (30..=86400).contains(&self.expires_in),
            "Invalid rollout limits"
        );
        ensure!(
            usize::from(!self.workers.is_empty())
                + usize::from(self.lan_group.is_some())
                + usize::from(self.all)
                == 1,
            "Select exactly one worker selector"
        );
        ensure!(
            self.workers.len() <= 14 && self.pre_signed.len() <= 14,
            "Too many deployment targets"
        );
        let mut unique = HashSet::new();
        for worker in &self.workers {
            crate::worker::config::validate_worker_id(worker)?;
            ensure!(unique.insert(worker), "Duplicate deployment target");
        }
        if let Some(group) = &self.lan_group {
            signing::identity(group)?;
        }
        if let Some(worker) = &self.canary_worker_id {
            crate::worker::config::validate_worker_id(worker)?;
        }
        if self.action.needs_model() {
            signing::identity(self.model_id.as_deref().context("Missing model")?)?;
            signing::identity(self.version.as_deref().context("Missing version")?)?;
        } else {
            ensure!(
                self.model_id.is_none() && self.version.is_none(),
                "Unexpected control model"
            );
        }
        ensure!(
            signing::canonical(self)?.len() <= 240_000,
            "Deployment request too large"
        );
        Ok(())
    }

    fn digest(&self) -> Result<String> {
        let mut request = self.clone();
        request.confirmation = None;
        Ok(signing::sha256(&signing::canonical(&request)?))
    }
}

async fn lifecycle_audit(
    transaction: &Transaction<'_>,
    actor: &str,
    target: &str,
    action: &str,
    outcome: &str,
    correlation: &str,
) -> Result<()> {
    transaction.execute("INSERT INTO audit_log(actor_json,target,action,outcome,correlation_id) VALUES($1::text::jsonb,$2,$3,$4,$5)", &[&json!({"id":actor}).to_string(),&target,&action,&outcome,&correlation]).await?;
    Ok(())
}

impl Cluster {
    fn signer(&self) -> Result<&super::signing::SigningService> {
        self.signing
            .as_deref()
            .context("Signing service unavailable")
    }

    pub async fn register_manifest(&self, actor: &str, manifest: SignedManifest) -> Result<Value> {
        ensure!(actor.starts_with("admin:"), "Admin required");
        manifest.verify(&self.signer()?.public_key)?;
        let model = &manifest.manifest;
        let digest = model.digest()?;
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        guard(&transaction, &self.owner).await?;
        transaction
            .execute(
                "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
                &[&format!(
                    "model:{}@{}",
                    model.model_id.to_ascii_lowercase(),
                    model.version.to_ascii_lowercase()
                )],
            )
            .await?;
        ensure!(transaction.query_opt("SELECT id FROM model_versions WHERE lower(model_id)=lower($1) AND lower(version)=lower($2) AND (model_id<>$1 OR version<>$2)", &[&model.model_id,&model.version]).await?.is_none(),"Case-colliding model identity rejected");
        let inserted = transaction.execute("INSERT INTO model_versions(id,model_id,version,workload,runtime,manifest_json,manifest_sha256,signature_b64,min_vram_mb,min_disk_bytes,runtime_version) VALUES($1,$2,$3,$4,$5,$6::text::jsonb,$7,$8,$9,$10,$11) ON CONFLICT(model_id,version) DO NOTHING", &[&protocol::identifier(),&model.model_id,&model.version,&model.workload,&model.runtime,&String::from_utf8(signing::canonical(model)?)?,&digest,&manifest.signature_b64,&(model.min_vram_mb as i64),&(model.min_disk_bytes as i64),&model.runtime_version]).await?;
        if inserted == 0 {
            ensure!(transaction.query_one("SELECT manifest_sha256 FROM model_versions WHERE model_id=$1 AND version=$2", &[&model.model_id,&model.version]).await?.get::<_,String>(0) == digest, "Immutable manifest version conflict");
        }
        lifecycle_audit(
            &transaction,
            actor,
            &format!("{}@{}", model.model_id, model.version),
            "model.register",
            "success",
            &digest,
        )
        .await?;
        transaction.commit().await?;
        Ok(json!({"model_id":model.model_id,"version":model.version,"manifest_sha256":digest}))
    }

    pub async fn manifests(&self) -> Result<Vec<Value>> {
        let connection = self.pool()?.acquire().await?;
        connection
            .client()
            .query(
                "SELECT row_to_json(m)::text FROM model_versions m ORDER BY model_id,version",
                &[],
            )
            .await?
            .iter()
            .map(row_json)
            .collect()
    }

    pub async fn confirm_deployment(
        &self,
        actor: &str,
        request: &DeploymentRequest,
    ) -> Result<String> {
        ensure!(actor.starts_with("admin:"), "Admin required");
        request.validate()?;
        let token = protocol::identifier();
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        guard(&transaction, &self.owner).await?;
        transaction
            .execute(
                "DELETE FROM operation_confirmations WHERE expires_at<now()",
                &[],
            )
            .await?;
        transaction.execute("INSERT INTO operation_confirmations(nonce_hash,actor,request_sha256,expires_at) VALUES($1,$2,$3,now()+interval '2 minutes')", &[&protocol::token_hash(&token),&actor,&request.digest()?]).await?;
        transaction.commit().await?;
        Ok(token)
    }

    pub async fn create_deployment(
        &self,
        actor: &str,
        request: DeploymentRequest,
    ) -> Result<Value> {
        ensure!(actor.starts_with("admin:"), "Admin required");
        request.validate()?;
        let signer = self.signer()?;
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        guard(&transaction, &self.owner).await?;
        let workers: Vec<String> = transaction
            .query(
                "SELECT id FROM workers WHERE $1 OR id=ANY($2) OR lan_group_id=$3 ORDER BY id",
                &[&request.all, &request.workers, &request.lan_group],
            )
            .await?
            .iter()
            .map(|row| row.get(0))
            .collect();
        ensure!(
            !workers.is_empty()
                && workers.len() <= 14
                && (request.workers.is_empty() || workers.len() == request.workers.len()),
            "Deployment target not found"
        );
        let canary = request.canary_worker_id.clone().unwrap_or_else(|| {
            workers
                .iter()
                .find(|worker| worker.as_str() == "PC01")
                .unwrap_or(&workers[0])
                .clone()
        });
        ensure!(
            workers.contains(&canary),
            "Canary must be a deployment target"
        );
        let manifest: Option<SignedManifest> = if request.action.needs_model() {
            let row = transaction.query_opt("SELECT manifest_json::text,signature_b64 FROM model_versions WHERE model_id=$1 AND version=$2 AND NOT deprecated", &[&request.model_id,&request.version]).await?.context("Model not found")?;
            let signed = SignedManifest {
                manifest: serde_json::from_str(row.get(0))?,
                signature_b64: row.get(1),
            };
            signed.verify(&signer.public_key)?;
            Some(signed)
        } else {
            None
        };
        let now = chrono::Utc::now().timestamp();
        let mut expiry = now + request.expires_in;
        let digest = manifest
            .as_ref()
            .map(|manifest| manifest.manifest.digest())
            .transpose()?
            .unwrap_or_default();
        let mut envelopes = Vec::new();
        ensure!(
            request.pre_signed.is_empty() || request.pre_signed.len() == workers.len(),
            "Offline envelopes must cover every target"
        );
        let mut ids = HashSet::new();
        let mut nonces = HashSet::new();
        for worker in &workers {
            let signed = if request.pre_signed.is_empty() {
                signer.sign(Operation {
                    operation_id: protocol::identifier(),
                    target_worker_id: worker.clone(),
                    action: request.action,
                    manifest_sha256: digest.clone(),
                    issued_at: now,
                    expires_at: expiry,
                    nonce: protocol::identifier(),
                    model_id: request.model_id.clone(),
                    version: request.version.clone(),
                    manifest: manifest.clone(),
                    sources: request.sources.clone(),
                })?
            } else {
                let signed = request
                    .pre_signed
                    .iter()
                    .find(|signed| &signed.operation.target_worker_id == worker)
                    .context("Offline target missing")?
                    .clone();
                signer.validate(&signed)?;
                let operation = &signed.operation;
                ensure!(
                    operation.action == request.action
                        && operation.model_id == request.model_id
                        && operation.version == request.version
                        && operation.manifest_sha256 == digest
                        && operation.expires_at <= now + request.expires_in,
                    "Offline operation differs from requested deployment"
                );
                expiry = expiry.min(operation.expires_at);
                signed
            };
            ensure!(
                ids.insert(signed.operation.operation_id.clone())
                    && nonces.insert(signed.operation.nonce.clone()),
                "Duplicate signed operation identity"
            );
            envelopes.push(signed);
        }
        if request.action.destructive() {
            let confirmation = request
                .confirmation
                .as_deref()
                .context("Explicit confirmation required")?;
            ensure!(transaction.execute("UPDATE operation_confirmations SET consumed_at=now() WHERE nonce_hash=$1 AND actor=$2 AND request_sha256=$3 AND consumed_at IS NULL AND expires_at>now()", &[&protocol::token_hash(confirmation),&actor,&request.digest()?]).await? == 1, "Confirmation expired or mismatched");
        }
        let id = protocol::identifier();
        transaction
            .execute(
                "INSERT INTO users(id) VALUES($1) ON CONFLICT DO NOTHING",
                &[&actor],
            )
            .await?;
        ensure!(
            transaction
                .query_one("SELECT status FROM users WHERE id=$1 FOR UPDATE", &[&actor])
                .await?
                .get::<_, String>(0)
                == "active",
            "Admin disabled"
        );
        transaction.execute("INSERT INTO deployments(id,parent_op_id,action,model_id,version,target_selector_json,canary_worker_id,batch_size,failure_threshold,status,created_by,expires_at) VALUES($1,$2,$3,$4,$5,$6::text::jsonb,$7,$8,$9,'CANARY',$10,to_timestamp($11::double precision))", &[&id,&id,&request.action.name(),&request.model_id,&request.version,&json!({"workers":workers}).to_string(),&canary,&request.batch_size,&request.failure_threshold,&actor,&(expiry as f64)]).await?;
        for signed in envelopes {
            transaction.execute("INSERT INTO deployment_targets(id,deployment_id,worker_id,operation_id,envelope_json) VALUES($1,$2,$3,$4,$5::text::jsonb)", &[&protocol::identifier(),&id,&signed.operation.target_worker_id,&signed.operation.operation_id,&serde_json::to_string(&signed)?]).await?;
        }
        lifecycle_audit(
            &transaction,
            actor,
            &id,
            "deployment.create",
            "success",
            &id,
        )
        .await?;
        transaction.commit().await?;
        self.deployment(&id).await
    }

    pub async fn deployment(&self, id: &str) -> Result<Value> {
        let connection = self.pool()?.acquire().await?;
        let row = connection.client().query_opt("SELECT (to_jsonb(d)||jsonb_build_object('targets',(SELECT coalesce(jsonb_agg(to_jsonb(t)-'envelope_json' ORDER BY t.worker_id),'[]'::jsonb) FROM deployment_targets t WHERE t.deployment_id=d.id)))::text FROM deployments d WHERE d.id=$1", &[&id]).await?.context("Deployment not found")?;
        row_json(&row)
    }

    pub async fn deployments(&self) -> Result<Vec<Value>> {
        let connection = self.pool()?.acquire().await?;
        connection
            .client()
            .query(
                "SELECT row_to_json(d)::text FROM deployments d ORDER BY created_at DESC LIMIT 100",
                &[],
            )
            .await?
            .iter()
            .map(row_json)
            .collect()
    }

    pub async fn confirm_deployment_control(
        &self,
        actor: &str,
        id: &str,
        action: &str,
    ) -> Result<String> {
        ensure!(
            actor.starts_with("admin:") && matches!(action, "cancel" | "resume"),
            "Admin and valid control required"
        );
        let token = protocol::identifier();
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        guard(&transaction, &self.owner).await?;
        ensure!(
            transaction
                .query_opt("SELECT id FROM deployments WHERE id=$1", &[&id])
                .await?
                .is_some(),
            "Deployment not found"
        );
        transaction.execute("INSERT INTO operation_confirmations(nonce_hash,actor,request_sha256,expires_at) VALUES($1,$2,$3,now()+interval '2 minutes')",&[&protocol::token_hash(&token),&actor,&protocol::token_hash(&format!("deployment:{id}:{action}"))]).await?;
        transaction.commit().await?;
        Ok(token)
    }

    pub async fn control_deployment(
        &self,
        actor: &str,
        id: &str,
        action: &str,
        confirmation: &str,
    ) -> Result<Value> {
        ensure!(actor.starts_with("admin:"), "Admin required");
        ensure!(
            matches!(action, "cancel" | "resume"),
            "Invalid deployment control"
        );
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        guard(&transaction, &self.owner).await?;
        let row = transaction
            .query_opt(
                "SELECT status FROM deployments WHERE id=$1 AND expires_at>now() FOR UPDATE",
                &[&id],
            )
            .await?
            .context("Deployment not found or expired")?;
        let state: &str = row.get(0);
        ensure!(
            !["SUCCEEDED", "CANCELLED", "EXPIRED"].contains(&state),
            "Deployment is terminal"
        );
        ensure!(transaction.execute("UPDATE operation_confirmations SET consumed_at=now() WHERE nonce_hash=$1 AND actor=$2 AND request_sha256=$3 AND expires_at>now() AND consumed_at IS NULL",&[&protocol::token_hash(confirmation),&actor,&protocol::token_hash(&format!("deployment:{id}:{action}"))]).await?==1,"Control confirmation expired or mismatched");
        let mut cancelled_workers = Vec::<String>::new();
        if action == "cancel" {
            transaction
                .execute(
                    "UPDATE deployments SET status='CANCELLED' WHERE id=$1",
                    &[&id],
                )
                .await?;
            transaction.execute("UPDATE deployment_targets SET status='CANCELLED',updated_at=now() WHERE deployment_id=$1 AND status='PENDING'", &[&id]).await?;
            cancelled_workers=transaction.query("UPDATE workers w SET runtime_healthy=false FROM deployment_targets t WHERE t.deployment_id=$1 AND t.worker_id=w.id AND t.status='RUNNING' RETURNING w.id",&[&id]).await?.iter().map(|row|row.get(0)).collect();
            transaction
                .execute(
                    "UPDATE worker_models SET is_loaded=false WHERE worker_id=ANY($1)",
                    &[&cancelled_workers],
                )
                .await?;
        } else {
            ensure!(state == "PAUSED", "Deployment is not paused");
            ensure!(transaction.query_one("SELECT count(*)=0 FROM deployment_targets t JOIN deployments d ON d.id=t.deployment_id WHERE d.id=$1 AND t.worker_id=d.canary_worker_id AND t.status<>'SUCCEEDED'", &[&id]).await?.get::<_,bool>(0), "Failed canary requires a new deployment");
            transaction.execute("UPDATE deployments SET status='RUNNING',failure_threshold=LEAST(14,failure_threshold+(SELECT count(*)::integer FROM deployment_targets WHERE deployment_id=$1 AND status='FAILED')) WHERE id=$1", &[&id]).await?;
        }
        lifecycle_audit(
            &transaction,
            actor,
            id,
            &format!("deployment.{action}"),
            "success",
            id,
        )
        .await?;
        transaction.commit().await?;
        for worker in cancelled_workers {
            self.fence_transport(&worker);
        }
        self.deployment(id).await
    }
}
