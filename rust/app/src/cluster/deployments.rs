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

/// Shared boundary for Task 7's trusted role/MFA authority. Never deserialize
/// this type from API input: token/dashboard authentication carries no MFA.
#[derive(Clone)]
pub struct LifecycleActor {
    pub(super) principal: String,
    mfa_verified_at: Option<chrono::DateTime<chrono::Utc>>,
    session_hash: Option<String>,
    session_expires_at: Option<chrono::DateTime<chrono::Utc>>,
    #[cfg(test)]
    test_assured: bool,
}

impl LifecycleActor {
    pub fn authenticated_admin(principal: &str) -> Result<Self> {
        ensure!(
            principal.starts_with("admin:") && principal.len() <= 256,
            "Admin required"
        );
        Ok(Self {
            principal: principal.into(),
            mfa_verified_at: None,
            session_hash: None,
            session_expires_at: None,
            #[cfg(test)]
            test_assured: false,
        })
    }

    pub(crate) fn from_principal(actor: &super::security::Principal) -> Result<Self> {
        ensure!(actor.is_admin(), "Admin required");
        Ok(Self {
            principal: actor.id.clone(),
            mfa_verified_at: actor.mfa_verified_at,
            session_hash: actor.session_hash.clone(),
            session_expires_at: actor.session_expires_at,
            #[cfg(test)]
            test_assured: false,
        })
    }

    fn scope(&self) -> String {
        format!(
            "{}#{}",
            self.principal,
            self.session_hash.as_deref().unwrap_or("unassured")
        )
    }

    async fn authorize(&self, tx: &Transaction<'_>, fresh: bool) -> Result<()> {
        #[cfg(test)]
        if self.test_assured {
            return Ok(());
        }
        super::security::require_admin(tx, &self.principal).await?;
        if let Some(session) = &self.session_hash {
            ensure!(tx.query_opt("SELECT id_hash FROM cluster_sessions WHERE id_hash=$1 AND user_id=$2 AND revoked_at IS NULL AND expires_at>now()", &[&session,&self.principal]).await?.is_some(),"Admin session expired or revoked");
            if fresh {
                super::security_api::require_assurance(tx, &self.principal, session).await?;
            }
        } else {
            ensure!(!fresh, "Fresh actor-bound admin MFA assurance required");
        }
        Ok(())
    }

    pub fn require_fresh_mfa(&self) -> Result<()> {
        let verified = self
            .mfa_verified_at
            .context("Fresh actor-bound admin MFA assurance required")?;
        let age = chrono::Utc::now().signed_duration_since(verified);
        ensure!(
            age >= chrono::Duration::zero()
                && age < chrono::Duration::seconds(super::security::SESSION_TTL_SECONDS)
                && self.session_expires_at.is_some_and(|end| end > chrono::Utc::now()),
            "Fresh actor-bound admin MFA assurance required"
        );
        Ok(())
    }

    #[cfg(test)]
    fn assured_fixture(principal: &str) -> Self {
        Self {
            principal: principal.into(),
            mfa_verified_at: Some(chrono::Utc::now()),
            session_hash: None,
            session_expires_at: Some(chrono::Utc::now() + chrono::Duration::hours(48)),
            test_assured: true,
        }
    }
}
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<crate::worker::command_config::CommandInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transfer: Option<crate::cluster::packages::Transfer>,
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
        let mut payload = json!({"operation_id":operation,"seq":sequence,"stage":stage,"bytes_downloaded":bytes,"total_bytes":total,"success":success,"error_code":if success==Some(false) {Some("operation_failed")} else {None}});
        if target.get::<_, &str>(4) == "EXECUTE_COMMAND" && frame.kind == "OP_RESULT" {
            if let Some(value) = frame.data.get("result").filter(|value| !value.is_null()) {
                if value["outcome"] == "interrupted_unknown" {
                    ensure!(
                        success == Some(false),
                        "Unknown command outcome cannot succeed"
                    );
                    payload["result"] =
                        json!({"outcome":"interrupted_unknown","automatic_retry":false});
                } else {
                    let result: crate::worker::command_config::CommandResult =
                        serde_json::from_value(value.clone())?;
                    result.validate()?;
                    let row = transaction.query_one("SELECT envelope_json::text FROM deployment_targets WHERE operation_id=$1", &[&operation]).await?;
                    let envelope: SignedOperation = serde_json::from_str(row.get(0))?;
                    let command = envelope
                        .operation
                        .command
                        .context("Missing signed command")?;
                    ensure!(
                        result.profile_id == command.input.profile_id
                            && result.profile_sha256 == command.profile_sha256
                            && Some(result.success) == success,
                        "Command result differs from signed profile or status"
                    );
                    payload["result"] = serde_json::to_value(result)?;
                }
            }
        }
        if matches!(target.get::<_, &str>(4), "FETCH_PACKAGE" | "SYNC_PACKAGE") && frame.kind == "OP_RESULT" {
            if let Some(value) = frame.data.get("result").filter(|value| !value.is_null()) {
                if success == Some(true) {
                    let receipt = value.get("receipt").context("Package operation missing receipt")?;
                    let envelope_text: String = transaction.query_one("SELECT envelope_json::text FROM deployment_targets WHERE operation_id=$1", &[&operation]).await?.get(0);
                    let envelope: SignedOperation = serde_json::from_str(&envelope_text)?;
                    let transfer = envelope.operation.transfer.context("Package operation missing transfer")?;
                    let location: crate::cluster::packages::Location = serde_json::from_value(receipt.clone())?;
                    location.matches(&transfer, worker)?;
                    transaction.execute("INSERT INTO model_locations(id,package_sha256,worker_id,storage_root,relative_path,resolved_path,source_worker_id,transferred_bytes,receipt_json) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9::text::jsonb) ON CONFLICT(worker_id,package_sha256,storage_root,relative_path) DO UPDATE SET resolved_path=excluded.resolved_path,source_worker_id=excluded.source_worker_id,transferred_bytes=excluded.transferred_bytes,receipt_json=excluded.receipt_json,verified_at=now()", &[&protocol::identifier(),&location.package_sha256,&worker,&location.storage_root,&location.path,&location.resolved_path,&location.source_worker_id,&(location.transferred_bytes as i64),&receipt.to_string()]).await?;
                    payload["result"] = value.clone();
                }
            }
        }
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
    pub(crate) fn validate_for_api(&self) -> Result<()> { self.validate() }
    fn validate(&self) -> Result<()> {
        ensure!(
            (1..=256).contains(&self.batch_size)
                && (1..=10_000).contains(&self.failure_threshold)
                && (30..=86400).contains(&self.expires_in),
            "Invalid rollout limits"
        );
        if self.action == Action::UpdateAgent {
            ensure!(
                self.expires_in <= 3600,
                "Worker update lifetime cannot exceed one hour"
            );
            ensure!(
                self.sources.is_empty(),
                "Worker update sources are controlled by the master"
            );
            ensure!(
                self.pre_signed.is_empty(),
                "Worker updates must be signed by the configured master"
            );
        }
        ensure!(
            usize::from(!self.workers.is_empty())
                + usize::from(self.lan_group.is_some())
                + usize::from(self.all)
                == 1,
            "Select exactly one worker selector"
        );
        ensure!(
            self.workers.len() <= 10_000 && self.pre_signed.len() <= 10_000,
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
        if self.action == Action::ExecuteCommand {
            self.command
                .as_ref()
                .context("Missing command profile request")?
                .validate()?;
            ensure!(
                self.sources.is_empty(),
                "Command operations cannot contain artifact grants"
            );
        } else {
            ensure!(self.command.is_none(), "Unexpected command parameters");
        }
        if matches!(self.action, Action::FetchPackage | Action::SyncPackage) {
            self.transfer.as_ref().context("Package transfer required")?.validate()?;
        } else { ensure!(self.transfer.is_none(), "Unexpected package transfer"); }
        ensure!(
            signing::canonical(self)?.len() <= 2_000_000,
            "Deployment request too large"
        );
        Ok(())
    }

    async fn target_workers(&self, transaction: &Transaction<'_>) -> Result<Vec<String>> {
        let update = self.action == Action::UpdateAgent;
        let workers: Vec<String> = transaction
            .query(
                "SELECT id FROM workers WHERE ($1 OR id=ANY($2) OR lan_group_id=$3) AND (NOT $4 OR lower(split_part(os_info,'-',1))='windows') ORDER BY id LIMIT 10001",
                &[&self.all, &self.workers, &self.lan_group, &update],
            )
            .await?
            .into_iter()
            .map(|row| row.get(0))
            .collect();
        ensure!(
            !workers.is_empty()
                && workers.len() <= 10_000
                && (self.workers.is_empty() || workers.len() == self.workers.len()),
            "{}",
            if update {
                "Worker updates require registered Windows targets"
            } else {
                "Deployment target not found"
            }
        );
        if let Some(canary) = &self.canary_worker_id {
            ensure!(workers.contains(canary), "Canary must be a deployment target");
        }
        Ok(workers)
    }

    fn digest(&self) -> Result<String> {
        let mut request = self.clone();
        request.confirmation = None;
        Ok(signing::sha256(&signing::canonical(&request)?))
    }

    fn digest_for_signer(&self, signer: &signing::SigningService) -> Result<String> {
        if self.action != Action::UpdateAgent {
            return self.digest();
        }
        let mut request = self.clone();
        request.confirmation = None;
        let base = signer
            .worker_release_base_display()
            .context("WORKER_RELEASE_BASE_URL is required for worker updates")?;
        Ok(signing::sha256(&signing::canonical(&(request, base))?))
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
    transaction.execute("INSERT INTO audit_log(actor_user_id,actor_json,target,action,outcome,correlation_id) VALUES((SELECT id FROM users WHERE id=$6),$1::text::jsonb,$2,$3,$4,$5)", &[&json!({"id":actor}).to_string(),&target,&action,&outcome,&correlation,&actor]).await?;
    Ok(())
}

impl Cluster {
    fn signer(&self) -> Result<&super::signing::SigningService> {
        self.signing
            .as_deref()
            .context("Signing service unavailable")
    }

    pub async fn register_manifest(&self, actor: &str, manifest: SignedManifest) -> Result<Value> {
        self.register_manifest_checked(actor, manifest, None).await
    }

    pub(crate) async fn register_guided_manifest(&self, actor: &LifecycleActor, model: signing::Manifest) -> Result<Value> {
        actor.require_fresh_mfa()?;
        let signed = self.signer()?.sign_manifest(model)?;
        self.register_manifest_checked(&actor.principal, signed, Some(actor)).await
    }

    async fn register_manifest_checked(&self, actor: &str, manifest: SignedManifest, assured: Option<&LifecycleActor>) -> Result<Value> {
        manifest.verify(&self.signer()?.public_key)?;
        let model = &manifest.manifest;
        let digest = model.digest()?;
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        guard(&transaction, &self.owner).await?;
        super::security::require_admin(&transaction, actor).await?;
        if let Some(assured) = assured {
            assured.authorize(&transaction, true).await?;
        }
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
        actor: &LifecycleActor,
        request: &DeploymentRequest,
    ) -> Result<String> {
        actor.require_fresh_mfa()?;
        let authority = actor;
        let actor = actor.scope();
        request.validate()?;
        let signer = self.signer()?;
        if request.action == Action::UpdateAgent {
            signer.worker_release_sources(chrono::Utc::now().timestamp() + request.expires_in)?;
        }
        let request_digest = request.digest_for_signer(signer)?;
        let token = protocol::identifier();
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        guard(&transaction, &self.owner).await?;
        authority.authorize(&transaction, true).await?;
        if request.action == Action::UpdateAgent {
            request.target_workers(&transaction).await?;
        }
        transaction
            .execute(
                "DELETE FROM operation_confirmations WHERE expires_at<now()",
                &[],
            )
            .await?;
        transaction.execute("INSERT INTO operation_confirmations(nonce_hash,actor,request_sha256,expires_at) VALUES($1,$2,$3,now()+interval '2 minutes')", &[&protocol::token_hash(&token),&actor,&request_digest]).await?;
        transaction.commit().await?;
        Ok(token)
    }

    pub async fn create_deployment(
        &self,
        actor: &LifecycleActor,
        request: DeploymentRequest,
    ) -> Result<Value> {
        self.create_deployment_once(actor, request, None).await
    }

    pub(crate) async fn create_deployment_once(
        &self,
        actor: &LifecycleActor,
        request: DeploymentRequest,
        source: Option<&str>,
    ) -> Result<Value> {
        if request.action.destructive() {
            actor.require_fresh_mfa()?;
        }
        let authority = actor;
        let scope = actor.scope();
        let actor = actor.principal.as_str();
        request.validate()?;
        let signer = self.signer()?;
        if request.action == Action::UpdateAgent {
            signer.worker_release_sources(chrono::Utc::now().timestamp() + request.expires_in)?;
        }
        let request_digest = request.digest_for_signer(signer)?;
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        guard(&transaction, &self.owner).await?;
        authority
            .authorize(&transaction, request.action.destructive())
            .await?;
        if let Some(source) = source {
            transaction
                .execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
                    &[&format!("telegram-deployment:{source}")],
                )
                .await?;
            if let Some(row) = transaction
                .query_opt("SELECT id FROM deployments WHERE source_key=$1", &[&source])
                .await?
            {
                let id: String = row.get(0);
                transaction.commit().await?;
                return self.deployment(&id).await;
            }
        }
        let workers = request.target_workers(&transaction).await?;
        if request.action == Action::SyncPackage {
            let transfer = request.transfer.as_ref().context("Missing LAN transfer")?;
            let source = transfer.source.as_ref().context("Missing source peer")?;
            ensure!(workers.len() == 1, "LAN sync requires one destination worker");
            let row = transaction.query_opt("SELECT receipt_json::text FROM model_locations WHERE worker_id=$1 AND package_sha256=$2 AND storage_root=$3 AND relative_path=$4", &[&source.worker_id, &transfer.recipe.digest()?, &transfer.source_storage_root, &transfer.source_path]).await?.context("Source has no verified package receipt")?;
            let location: super::packages::Location = serde_json::from_str(row.get(0))?;
            location.validate()?;
            ensure!(location.recipe == transfer.recipe, "Source recipe mismatch");
            for worker in [&source.worker_id, &workers[0]] {
                let row = transaction.query_opt("SELECT capabilities_json::text FROM workers WHERE id=$1 AND status='online' AND last_heartbeat_at>now()-interval '20 seconds' FOR SHARE", &[worker]).await?.context("LAN worker is not online")?;
                let capabilities: Value = serde_json::from_str(row.get(0))?;
                let lan = &capabilities["lan_sync"];
                let address: std::net::SocketAddr = serde_json::from_value(lan["address"].clone())?;
                if worker == &source.worker_id {
                    ensure!(source.address == address && lan["certificate_b64"].as_str() == Some(source.certificate_b64.as_str()), "Source LAN identity changed");
                } else {
                    ensure!(transfer.destination_ip == Some(address.ip()), "Destination LAN identity changed");
                }
            }
        }
        let canary = request.canary_worker_id.clone().unwrap_or_else(|| {
            workers
                .iter()
                .find(|worker| worker.as_str() == "PC01")
                .unwrap_or(&workers[0])
                .clone()
        });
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
        let sources = if request.action == Action::UpdateAgent {
            signer.worker_release_sources(expiry)?
        } else {
            request.sources.clone()
        };
        if request.action == Action::FetchPackage {
            if let Some(source_expiry) = sources.values().map(|grant| grant.expires_at).min() {
                expiry = expiry.min(source_expiry);
            }
        }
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
            let command = if let Some(input) = &request.command {
                let row = transaction.query_opt("SELECT w.capabilities_json::text,w.active_session_id FROM workers w JOIN worker_sessions s ON s.session_id=w.active_session_id JOIN worker_credentials c ON c.id=s.credential_id WHERE w.id=$1 AND w.status='online' AND w.last_heartbeat_at>now()-interval '20 seconds' AND s.status='active' AND s.registered AND s.master_id=$2 AND c.revoked_at IS NULL FOR SHARE OF w,s", &[&worker,&self.owner]).await?.context("Current fenced command inventory unavailable")?;
                let inventory: Value = serde_json::from_str(row.get(0))?;
                ensure!(
                    inventory["command_profiles_session"].as_str() == Some(row.get::<_, &str>(1)),
                    "Command inventory belongs to an old worker session"
                );
                let profiles: Vec<crate::worker::command_config::CommandInventory> =
                    serde_json::from_value(inventory["command_profiles"].clone())?;
                let profile = profiles
                    .iter()
                    .find(|profile| profile.id == input.profile_id)
                    .context("Command profile is not approved by target worker")?;
                profile.validate()?;
                Some(crate::worker::command_config::SignedCommand {
                    input: input.clone(),
                    profile_sha256: profile.profile_sha256.clone(),
                })
            } else {
                None
            };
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
                    sources: sources.clone(),
                    command: command.clone(),
                    transfer: request.transfer.clone(),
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
                        && operation.command == command
                        && operation.transfer == request.transfer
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
            ensure!(transaction.execute("UPDATE operation_confirmations SET consumed_at=now() WHERE nonce_hash=$1 AND actor=$2 AND request_sha256=$3 AND consumed_at IS NULL AND expires_at>now()", &[&protocol::token_hash(confirmation),&scope,&request_digest]).await? == 1, "Confirmation expired or mismatched");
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
        if let Some(transfer) = &request.transfer {
            let recipe = &transfer.recipe;
            transaction.execute("INSERT INTO model_packages(id,name,revision,source,recipe_json,recipe_sha256,created_by) VALUES($1,$2,$3,$4,$5::text::jsonb,$6,$7) ON CONFLICT(recipe_sha256) DO NOTHING", &[&protocol::identifier(), &recipe.name, &recipe.revision, &recipe.source, &serde_json::to_string(recipe)?, &recipe.digest()?, &actor]).await?;
        }
        transaction.execute("INSERT INTO deployments(id,parent_op_id,action,model_id,version,target_selector_json,canary_worker_id,batch_size,failure_threshold,status,created_by,expires_at) VALUES($1,$2,$3,$4,$5,$6::text::jsonb,$7,$8,$9,'CANARY',$10,to_timestamp($11::double precision))", &[&id,&id,&request.action.name(),&request.model_id,&request.version,&json!({"workers":workers}).to_string(),&canary,&request.batch_size,&request.failure_threshold,&actor,&(expiry as f64)]).await?;
        if let Some(source) = source {
            transaction
                .execute(
                    "UPDATE deployments SET source_key=$2 WHERE id=$1",
                    &[&id, &source],
                )
                .await?;
        }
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
        let row = connection.client().query_opt("SELECT (to_jsonb(d)||jsonb_build_object('targets',(SELECT coalesce(jsonb_agg((to_jsonb(t)-'envelope_json')||jsonb_build_object('result',(SELECT e.payload_json->'result' FROM operation_events e WHERE e.operation_id=t.operation_id AND e.stage IN ('complete','failed') ORDER BY e.seq DESC LIMIT 1)) ORDER BY t.worker_id),'[]'::jsonb) FROM deployment_targets t WHERE t.deployment_id=d.id)))::text FROM deployments d WHERE d.id=$1", &[&id]).await?.context("Deployment not found")?;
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
        actor: &LifecycleActor,
        id: &str,
        action: &str,
    ) -> Result<String> {
        actor.require_fresh_mfa()?;
        let authority = actor;
        let actor = actor.scope();
        ensure!(
            matches!(action, "cancel" | "resume"),
            "Admin and valid control required"
        );
        let token = protocol::identifier();
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        guard(&transaction, &self.owner).await?;
        authority.authorize(&transaction, true).await?;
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
        actor: &LifecycleActor,
        id: &str,
        action: &str,
        confirmation: &str,
    ) -> Result<Value> {
        actor.require_fresh_mfa()?;
        let authority = actor;
        let scope = actor.scope();
        let actor = actor.principal.as_str();
        ensure!(
            matches!(action, "cancel" | "resume"),
            "Invalid deployment control"
        );
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        guard(&transaction, &self.owner).await?;
        authority.authorize(&transaction, true).await?;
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
        ensure!(transaction.execute("UPDATE operation_confirmations SET consumed_at=now() WHERE nonce_hash=$1 AND actor=$2 AND request_sha256=$3 AND expires_at>now() AND consumed_at IS NULL",&[&protocol::token_hash(confirmation),&scope,&protocol::token_hash(&format!("deployment:{id}:{action}"))]).await?==1,"Control confirmation expired or mismatched");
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
            transaction.execute("UPDATE deployments SET status='RUNNING',failure_threshold=LEAST(10000,failure_threshold+(SELECT count(*)::integer FROM deployment_targets WHERE deployment_id=$1 AND status='FAILED')) WHERE id=$1", &[&id]).await?;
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

#[cfg(test)]
mod assurance_tests {
    use super::*;

    #[tokio::test]
    async fn worker_update_rollout_targets_only_registered_windows_workers() {
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            return;
        };
        let root =
            std::env::temp_dir().join(format!("forest-update-targets-{}", protocol::identifier()));
        std::fs::create_dir_all(&root).unwrap();
        let config = crate::db_pg::PgConfig::new(&url, root.to_str(), false, Some(4)).unwrap();
        let backend = crate::db_pg::PgBackend::connect(config).unwrap();
        use base64::Engine;
        let key = ring::signature::Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new())
            .unwrap();
        let private = base64::engine::general_purpose::STANDARD.encode(key.as_ref());
        let cluster = Cluster::with_signing(
            backend.cluster_pool(),
            signing::SigningService::new(Some(&private), None, vec![])
                .unwrap()
                .with_worker_release_base("https://releases.example/v1/")
                .unwrap(),
        );
        cluster.recover().await.unwrap();
        for (worker, os_info, group) in [
            ("UP01", Some("linux"), "fleet"),
            ("UP02", Some("windows"), "fleet"),
            ("UP03", Some("Windows-x64"), "other"),
            ("UP04", None, "fleet"),
        ] {
            cluster.enroll(worker, "admin:fixture").await.unwrap();
            let connection = cluster.pool().unwrap().acquire().await.unwrap();
            connection
                .client()
                .execute(
                    "UPDATE workers SET os_info=$2,lan_group_id=$3 WHERE id=$1",
                    &[&worker, &os_info, &group],
                )
                .await
                .unwrap();
        }

        let actor = LifecycleActor::assured_fixture("admin:alice");
        for (body, expected) in [
            (json!({"action":"UPDATE_AGENT","all":true}), json!(["UP02","UP03"])),
            (json!({"action":"UPDATE_AGENT","lan_group":"fleet"}), json!(["UP02"])),
            (json!({"action":"RESTART_AGENT","lan_group":"fleet"}), json!(["UP01","UP02","UP04"])),
        ] {
            let mut request: DeploymentRequest = serde_json::from_value(body).unwrap();
            request.confirmation = Some(cluster.confirm_deployment(&actor, &request).await.unwrap());
            let deployment = cluster.create_deployment(&actor, request).await.unwrap();
            assert_eq!(deployment["target_selector_json"]["workers"], expected);
            assert_eq!(deployment["canary_worker_id"], expected[0]);
        }
        for body in [
            json!({"action":"UPDATE_AGENT","workers":["UP01","UP02"]}),
            json!({"action":"UPDATE_AGENT","workers":["UP04"]}),
            json!({"action":"UPDATE_AGENT","all":true,"canary_worker_id":"UP01"}),
        ] {
            let request: DeploymentRequest = serde_json::from_value(body).unwrap();
            assert!(cluster.confirm_deployment(&actor, &request).await.is_err());
        }
    }

    #[tokio::test]
    async fn command_fanout_resolves_current_per_worker_digests_and_retains_bounded_results() {
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            return;
        };
        let root =
            std::env::temp_dir().join(format!("forest-command-pg-{}", protocol::identifier()));
        std::fs::create_dir_all(&root).unwrap();
        let config = crate::db_pg::PgConfig::new(&url, root.to_str(), false, Some(4)).unwrap();
        let backend = crate::db_pg::PgBackend::connect(config.clone()).unwrap();
        use base64::Engine;
        let key = ring::signature::Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new())
            .unwrap();
        let cluster = Cluster::with_signing(
            backend.cluster_pool(),
            signing::SigningService::new(
                Some(&base64::engine::general_purpose::STANDARD.encode(key.as_ref())),
                None,
                vec![],
            )
            .unwrap(),
        );
        cluster.recover().await.unwrap();
        let mut sessions = Vec::new();
        for (worker, digest) in [("PC01", "a".repeat(64)), ("PC02", "b".repeat(64))] {
            let token = cluster.enroll(worker, "admin:fixture").await.unwrap();
            let auth = cluster.connect_worker(worker, &token).await.unwrap();
            cluster.register(worker,&auth.session_id,&json!({"models":[],"vram_total_mb":0,"vram_free_mb":0,"disk_free_bytes":100000,"capacity":1,"runtime_healthy":false,
                "command_profiles":[{"id":"identity","profile_sha256":digest,"parameter_mode":"fixed","timeout_secs":10,"max_output_bytes":4096,"concurrency":1,"trust_grant":"fixed"}]})).await.unwrap();
            sessions.push((auth.session_id, auth.reconnect_token.unwrap()));
        }
        let alice = LifecycleActor::assured_fixture("admin:alice");
        let plain = LifecycleActor::authenticated_admin("admin:alice").unwrap();
        let mut request: DeploymentRequest = serde_json::from_value(
            json!({"action":"EXECUTE_COMMAND","all":true,"command":{"profile_id":"identity"}}),
        )
        .unwrap();
        assert!(cluster.confirm_deployment(&plain, &request).await.is_err());
        request.confirmation = Some(cluster.confirm_deployment(&alice, &request).await.unwrap());
        let mut tampered = request.clone();
        tampered.command.as_mut().unwrap().arguments = vec!["injected".into()];
        assert!(cluster.create_deployment(&alice, tampered).await.is_err());
        let deployment = cluster
            .create_deployment(&alice, request.clone())
            .await
            .unwrap();
        assert!(cluster.create_deployment(&alice, request).await.is_err());
        let frames = cluster.reconcile_deployments().await.unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0]["worker_id"], "PC01");
        assert_eq!(
            frames[0]["signed"]["operation"]["command"]["profile_sha256"],
            "a".repeat(64)
        );
        let result = json!({"profile_id":"identity","profile_sha256":"a".repeat(64),"exit_code":0,"timed_out":false,"success":true,"started_at":chrono::Utc::now().to_rfc3339(),"duration_ms":4,"stdout":"fixture-worker","stderr":"","stdout_truncated":false,"stderr_truncated":false,"truncated":false,"trust_grant":"fixed"});
        let frame:Frame=serde_json::from_value(protocol::envelope("OP_RESULT",&sessions[0].0,json!({"operation_id":frames[0]["operation_id"],"seq":1,"stage":"complete","success":true,"result":result}))).unwrap();
        let mut stale = frame.clone();
        stale.session_id = "old-session".into();
        assert!(cluster.apply_operation_frame("PC01", &stale).await.is_err());
        cluster.apply_operation_frame("PC01", &frame).await.unwrap();
        assert!(!cluster.apply_operation_frame("PC01", &frame).await.unwrap());
        let frames = cluster.reconcile_deployments().await.unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0]["worker_id"], "PC02");
        assert_eq!(
            frames[0]["signed"]["operation"]["command"]["profile_sha256"],
            "b".repeat(64)
        );
        let stored = cluster
            .deployment(deployment["id"].as_str().unwrap())
            .await
            .unwrap();
        assert_eq!(stored["targets"][0]["result"]["stdout"], "fixture-worker");
        let replacement = cluster
            .connect_worker("PC01", &sessions[0].1)
            .await
            .unwrap();
        let mut request:DeploymentRequest=serde_json::from_value(json!({"action":"EXECUTE_COMMAND","workers":["PC01"],"command":{"profile_id":"identity"}})).unwrap();
        request.confirmation = Some(cluster.confirm_deployment(&alice, &request).await.unwrap());
        assert!(cluster.create_deployment(&alice, request).await.is_err());
        assert_ne!(replacement.session_id, sessions[0].0);
        drop(cluster);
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

    #[test]
    fn fresh_assurance_is_private_actor_bound_and_expires() {
        for principal in ["admin:token", "admin:dashboard"] {
            assert!(
                LifecycleActor::authenticated_admin(principal)
                    .unwrap()
                    .require_fresh_mfa()
                    .is_err()
            );
        }
        let mut actor = LifecycleActor::assured_fixture("admin:alice");
        actor.require_fresh_mfa().unwrap();
        actor.mfa_verified_at = Some(chrono::Utc::now() - chrono::Duration::hours(49));
        assert!(actor.require_fresh_mfa().is_err());
        actor.mfa_verified_at = Some(chrono::Utc::now() + chrono::Duration::minutes(1));
        assert!(actor.require_fresh_mfa().is_err());
    }

    #[tokio::test]
    async fn assured_confirmation_binds_actor_request_and_one_use_without_production_bypass() {
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            return;
        };
        let root =
            std::env::temp_dir().join(format!("forest-assurance-{}", protocol::identifier()));
        std::fs::create_dir_all(&root).unwrap();
        let config = crate::db_pg::PgConfig::new(&url, root.to_str(), false, Some(4)).unwrap();
        let backend = crate::db_pg::PgBackend::connect(config.clone()).unwrap();
        use base64::Engine;
        let key = ring::signature::Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new())
            .unwrap();
        let private = base64::engine::general_purpose::STANDARD.encode(key.as_ref());
        let cluster = Cluster::with_signing(
            backend.cluster_pool(),
            signing::SigningService::new(Some(&private), None, vec![]).unwrap(),
        );
        cluster.recover().await.unwrap();
        cluster.enroll("PC01", "admin:fixture").await.unwrap();
        let alice = LifecycleActor::assured_fixture("admin:alice");
        let bob = LifecycleActor::assured_fixture("admin:bob");
        let plain = LifecycleActor::authenticated_admin("admin:alice").unwrap();
        let mut request: DeploymentRequest =
            serde_json::from_value(json!({"action":"RESTART_AGENT","workers":["PC01"]})).unwrap();
        assert!(cluster.confirm_deployment(&plain, &request).await.is_err());
        request.confirmation = Some(cluster.confirm_deployment(&alice, &request).await.unwrap());
        assert!(
            cluster
                .create_deployment(&plain, request.clone())
                .await
                .is_err()
        );
        assert!(
            cluster
                .create_deployment(&bob, request.clone())
                .await
                .is_err()
        );
        let mut changed = request.clone();
        changed.action = Action::Drain;
        assert!(cluster.create_deployment(&alice, changed).await.is_err());
        let deployment = cluster
            .create_deployment(&alice, request.clone())
            .await
            .unwrap();
        assert!(cluster.create_deployment(&alice, request).await.is_err());
        let id = deployment["id"].as_str().unwrap();
        for action in ["cancel", "resume"] {
            assert!(
                cluster
                    .confirm_deployment_control(&plain, id, action)
                    .await
                    .is_err()
            );
            assert!(
                cluster
                    .control_deployment(&plain, id, action, "nonce")
                    .await
                    .is_err()
            );
        }
        let confirmation = cluster
            .confirm_deployment_control(&alice, id, "cancel")
            .await
            .unwrap();
        assert!(
            cluster
                .control_deployment(&bob, id, "cancel", &confirmation)
                .await
                .is_err()
        );
        assert!(
            cluster
                .control_deployment(&alice, id, "resume", &confirmation)
                .await
                .is_err()
        );
        cluster
            .control_deployment(&alice, id, "cancel", &confirmation)
            .await
            .unwrap();
        assert!(
            cluster
                .control_deployment(&alice, id, "cancel", &confirmation)
                .await
                .is_err()
        );
        // Real master fencing at the restart handshake/redispatch boundary.
        let enrollment = cluster.enroll("PC02", "admin:fixture").await.unwrap();
        let old = cluster.connect_worker("PC02", &enrollment).await.unwrap();
        let inventory = json!({"models":[],"vram_total_mb":0,"vram_free_mb":0,"disk_free_bytes":1000000,"capacity":1,"runtime_healthy":false});
        cluster
            .register("PC02", &old.session_id, &inventory)
            .await
            .unwrap();
        let mut restart: DeploymentRequest =
            serde_json::from_value(json!({"action":"RESTART_AGENT","workers":["PC02"]})).unwrap();
        restart.confirmation = Some(cluster.confirm_deployment(&alice, &restart).await.unwrap());
        let deployment = cluster.create_deployment(&alice, restart).await.unwrap();
        let dispatch = cluster.reconcile_deployments().await.unwrap().remove(0);
        let event = |session: &str, seq: i64, kind: &str| {
            Frame::decode(&protocol::envelope(kind,session,json!({"operation_id":dispatch["operation_id"],"seq":seq,"stage":if kind=="OP_RESULT" {"complete"} else {"accepted"},"success":true})).to_string()).unwrap()
        };
        cluster
            .apply_operation_frame("PC02", &event(&old.session_id, 1, "OP_PROGRESS"))
            .await
            .unwrap();
        let fresh = cluster
            .connect_worker("PC02", old.reconnect_token.as_deref().unwrap())
            .await
            .unwrap();
        cluster
            .register("PC02", &fresh.session_id, &inventory)
            .await
            .unwrap();
        assert!(
            cluster
                .apply_operation_frame("PC02", &event(&old.session_id, 2, "OP_RESULT"))
                .await
                .is_err()
        );
        assert!(
            cluster
                .apply_operation_frame("PC02", &event(&fresh.session_id, 2, "OP_RESULT"))
                .await
                .is_err(),
            "REGISTER alone cannot complete old fenced operation"
        );
        let resent = cluster.reconcile_deployments().await.unwrap().remove(0);
        assert_eq!(resent["operation_id"], dispatch["operation_id"]);
        assert_eq!(resent["session_id"], fresh.session_id);
        assert!(
            !cluster
                .apply_operation_frame("PC02", &event(&fresh.session_id, 1, "OP_PROGRESS"))
                .await
                .unwrap()
        );
        assert!(
            cluster
                .apply_operation_frame("PC02", &event(&fresh.session_id, 3, "OP_RESULT"))
                .await
                .is_err(),
            "sequence gap must fail"
        );
        assert!(
            cluster
                .apply_operation_frame("PC02", &event(&fresh.session_id, 2, "OP_RESULT"))
                .await
                .unwrap()
        );
        cluster.reconcile_deployments().await.unwrap();
        assert_eq!(
            cluster
                .deployment(deployment["id"].as_str().unwrap())
                .await
                .unwrap()["status"],
            "SUCCEEDED"
        );
        drop(cluster);
        backend
            .cluster_pool()
            .acquire()
            .await
            .unwrap()
            .client()
            .batch_execute(&format!(
                "DROP SCHEMA \"{}\" CASCADE",
                config.schema.unwrap()
            ))
            .await
            .unwrap();
        drop(backend);
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
mod rollout_limit_tests {
    use super::{DeploymentRequest, signing};

    #[test]
    fn rollout_batch_limit_is_independent_of_target_count() {
        let request: DeploymentRequest = serde_json::from_value(serde_json::json!({
            "action": "RESTART_AGENT",
            "workers": ["PC01"],
            "batch_size": 256,
            "failure_threshold": 1,
            "expires_in": 3600
        }))
        .unwrap();
        assert!(request.validate().is_ok());
    }

    #[test]
    fn rollout_settings_reject_limits_above_independent_safety_bounds() {
        for (batch_size, failure_threshold) in [(257, 1), (1, 10_001)] {
            let request: DeploymentRequest = serde_json::from_value(serde_json::json!({
                "action": "RESTART_AGENT",
                "workers": ["PC01"],
                "batch_size": batch_size,
                "failure_threshold": failure_threshold,
                "expires_in": 3600
            }))
            .unwrap();
            assert!(request.validate().is_err());
        }
    }

    #[test]
    fn worker_updates_reject_dashboard_sources_and_long_lifetimes() {
        let mut request: DeploymentRequest = serde_json::from_value(serde_json::json!({
            "action":"UPDATE_AGENT",
            "workers":["PC01"],
            "expires_in":3600
        }))
        .unwrap();
        assert!(request.validate().is_ok());
        request.sources.insert(
            "release_binary".into(),
            super::SourceGrant {
                url: "https://attacker.example/9r-windows-x64.exe".into(),
                expires_at: chrono::Utc::now().timestamp() + 300,
            },
        );
        assert!(request.validate().is_err());
        request.sources.clear();
        request.expires_in = 3601;
        assert!(request.validate().is_err());
    }

    #[test]
    fn worker_update_confirmation_binds_the_master_release_directory() {
        use base64::Engine;
        let key = ring::signature::Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new())
            .unwrap();
        let private = base64::engine::general_purpose::STANDARD.encode(key.as_ref());
        let first = signing::SigningService::new(Some(&private), None, vec![])
            .unwrap()
            .with_worker_release_base("https://releases.example/tag-a/")
            .unwrap();
        let second = signing::SigningService::new(Some(&private), None, vec![])
            .unwrap()
            .with_worker_release_base("https://releases.example/tag-b/")
            .unwrap();
        let request: DeploymentRequest = serde_json::from_value(serde_json::json!({
            "action":"UPDATE_AGENT", "workers":["PC01"], "expires_in":3600
        }))
        .unwrap();
        assert_ne!(
            request.digest_for_signer(&first).unwrap(),
            request.digest_for_signer(&second).unwrap()
        );
    }
}
