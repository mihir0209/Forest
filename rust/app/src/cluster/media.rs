use super::{Cluster, api, media_storage::S3Storage, protocol};
use crate::routes::AppState;
use anyhow::{Context, Result, ensure};
use axum::{
    Extension, Json, Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;
use tokio_postgres::Transaction;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UploadRequest {
    job_id: String,
    attempt_id: String,
    sha256: String,
    bytes: u64,
    resource_type: String,
    format: String,
    artifact_index: u32,
}

#[cfg(test)]
#[path = "media_recovery_tests.rs"]
mod recovery_tests;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/v1/worker/media-upload", post(authorize_upload))
        .route(
            "/v1/worker/media-upload/{grant_id}/receipt",
            post(confirm_upload),
        )
        .route("/v1/media/{asset_id}", get(deliver_asset))
}

fn worker_headers(headers: &HeaderMap) -> Result<(String, String, String)> {
    let worker = headers
        .get("x-worker-id")
        .and_then(|value| value.to_str().ok())
        .context("worker identity required")?
        .to_owned();
    let session = headers
        .get("x-worker-session")
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.is_empty() && value.len() <= 128)
        .context("worker session required")?
        .to_owned();
    let token = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .filter(|value| !value.is_empty() && value.len() <= 8192)
        .context("worker credential required")?
        .to_owned();
    Ok((worker, session, token))
}

async fn authorize_upload(
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
    storage: Option<Extension<S3Storage>>,
    Json(request): Json<UploadRequest>,
) -> Response {
    let (worker, session, token) = match worker_headers(&headers) {
        Ok(value) => value,
        Err(_) => return api::failure(StatusCode::UNAUTHORIZED, "worker authorization required"),
    };
    let storage = match storage
        .map(|Extension(storage)| Ok(storage))
        .unwrap_or_else(S3Storage::from_env)
    {
        Ok(storage) => storage,
        Err(_) => {
            return api::failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "approved media storage unavailable",
            );
        }
    };
    match cluster
        .create_media_grant(&storage, &worker, &session, &token, request)
        .await
    {
        Ok((grant, target)) => {
            Json(json!({"grant_id":grant["id"],"asset_id":grant["asset_id"],"upload":target}))
                .into_response()
        }
        Err(error) => api::error(error),
    }
}

async fn confirm_upload(
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
    storage: Option<Extension<S3Storage>>,
    Path(grant_id): Path<String>,
) -> Response {
    let (worker, session, token) = match worker_headers(&headers) {
        Ok(value) => value,
        Err(_) => return api::failure(StatusCode::UNAUTHORIZED, "worker authorization required"),
    };
    let storage = match storage
        .map(|Extension(storage)| Ok(storage))
        .unwrap_or_else(S3Storage::from_env)
    {
        Ok(storage) => storage,
        Err(_) => {
            return api::failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "approved media storage unavailable",
            );
        }
    };
    match cluster
        .verify_media_grant(&storage, &worker, &session, &token, &grant_id)
        .await
    {
        Ok(receipt) => Json(receipt).into_response(),
        Err(error) => api::error(error),
    }
}

async fn deliver_asset(
    State(state): State<AppState>,
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
    storage: Option<Extension<S3Storage>>,
    Path(asset_id): Path<String>,
) -> Response {
    let actor = match api::actor(&state, &headers) {
        Ok(actor) => actor,
        Err(response) => return response,
    };
    let storage = match storage
        .map(|Extension(storage)| Ok(storage))
        .unwrap_or_else(S3Storage::from_env)
    {
        Ok(storage) => storage,
        Err(_) => {
            return api::failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "approved media storage unavailable",
            );
        }
    };
    let result = async {
        let connection=cluster.pool()?.acquire().await?;
        let row=connection.client().query_opt("SELECT a.id,g.object_key,a.bytes,a.format FROM media_assets a JOIN media_upload_grants g ON g.asset_id=a.id WHERE a.id=$1 AND EXISTS(SELECT 1 FROM users u WHERE u.id=$2 AND u.status='active') AND (a.user_id=$2 OR EXISTS(SELECT 1 FROM user_roles ur JOIN roles r ON r.id=ur.role_id WHERE ur.user_id=$2 AND r.name='admin')) AND (a.expires_at IS NULL OR a.expires_at>now())", &[&asset_id,&actor]).await?.context("media asset not found or not authorized")?;
        Ok::<_,anyhow::Error>(json!({"asset_id":row.get::<_,String>(0),"url":storage.delivery_url(row.get::<_,&str>(1),120)?,"expires_in":120,"bytes":row.get::<_,i64>(2),"format":row.get::<_,String>(3)}))
    }.await;
    match result {
        Ok(body) => (
            StatusCode::TEMPORARY_REDIRECT,
            [
                (axum::http::header::CACHE_CONTROL, "no-store"),
                (
                    axum::http::header::LOCATION,
                    body["url"].as_str().unwrap_or(""),
                ),
            ],
            Json(body.clone()),
        )
            .into_response(),
        Err(error) => api::error(error),
    }
}

impl Cluster {
    async fn create_media_grant(
        &self,
        storage: &S3Storage,
        worker: &str,
        session: &str,
        token: &str,
        request: UploadRequest,
    ) -> Result<(Value, super::media_storage::UploadTarget)> {
        ensure!(
            request.job_id.len() <= 128 && request.attempt_id.len() <= 128,
            "Invalid job identity"
        );
        ensure!(
            request.artifact_index <= 31
                && request.bytes > 0
                && request.bytes <= 2 * 1024 * 1024 * 1024,
            "Media output exceeds allowed limit"
        );
        ensure!(
            request.sha256.len() == 64
                && request
                    .sha256
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase()),
            "Invalid media digest"
        );
        ensure!(
            matches!(
                request.format.as_str(),
                "png"
                    | "jpg"
                    | "jpeg"
                    | "webp"
                    | "mp4"
                    | "webm"
                    | "mp3"
                    | "wav"
                    | "flac"
                    | "aac"
                    | "opus"
                    | "ogg"
            ),
            "Unsupported output format"
        );
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        super::store::guard(&transaction, &self.owner).await?;
        let row = transaction
            .query_opt(
                "SELECT j.user_id,j.workload,j.cancel_requested,j.deadline_at>now(),m.runtime FROM jobs j JOIN model_versions m ON m.model_id=j.model_id AND m.version=j.model_version WHERE j.id=$1 AND j.status='RUNNING' FOR UPDATE OF j",
                &[&request.job_id],
            )
            .await?
            .context("current attempt unavailable")?;
        authenticate_worker(&transaction, &self.owner, worker, session, token).await?;
        let attempt = transaction
            .query_opt(
                "SELECT a.status FROM job_attempts a JOIN resource_leases l USING(attempt_id) WHERE a.job_id=$1 AND a.attempt_id=$2 AND a.worker_id=$3 AND a.session_id=$4 AND l.released_at IS NULL AND l.expires_at>now() FOR UPDATE OF a,l",
                &[&request.job_id, &request.attempt_id, &worker, &session],
            )
            .await?
            .context("current attempt unavailable")?;
        let user_id: String = row.get(0);
        let workload: &str = row.get(1);
        if row.get::<_, &str>(4) == "openai-compatible" || workload == "audio" {
            ensure!(
                request.bytes <= 64 * 1024 * 1024 && request.artifact_index <= 3,
                "Endpoint artifact exceeds count or byte cap"
            );
        }
        ensure!(
            matches!(workload, "image" | "video" | "audio") && request.resource_type == workload,
            "Output workload mismatch"
        );
        ensure!(
            attempt.get::<_, &str>(0) == "RUNNING"
                && !row.get::<_, bool>(2)
                && row.get::<_, bool>(3),
            "attempt is not live"
        );
        ensure!(
            (workload == "image"
                && matches!(request.format.as_str(), "png" | "jpg" | "jpeg" | "webp"))
                || (workload == "video" && matches!(request.format.as_str(), "mp4" | "webm"))
                || (workload == "audio"
                    && matches!(
                        request.format.as_str(),
                        "mp3" | "wav" | "flac" | "aac" | "opus" | "ogg"
                    )),
            "Media format does not match workload"
        );
        let content_type = match request.format.as_str() {
            "png" => "image/png",
            "jpg" | "jpeg" => "image/jpeg",
            "webp" => "image/webp",
            "mp4" => "video/mp4",
            "webm" => "video/webm",
            "mp3" => "audio/mpeg",
            "wav" => "audio/wav",
            "flac" => "audio/flac",
            "aac" => "audio/aac",
            "opus" => "audio/opus",
            "ogg" => "audio/ogg",
            _ => unreachable!(),
        };
        let user = transaction
            .query_one(
                "SELECT status,quota_policy_json::text FROM users WHERE id=$1 FOR UPDATE",
                &[&user_id],
            )
            .await?;
        ensure!(user.get::<_, &str>(0) == "active", "user disabled");
        let policy: Value = serde_json::from_str(user.get(1))?;
        let daily = media_quota(&policy)?;
        let existing=transaction.query_opt("SELECT id,asset_id,sha256,bytes,workload,format,object_key,state,expires_at>now() FROM media_upload_grants WHERE attempt_id=$1 AND artifact_index=$2 FOR UPDATE", &[&request.attempt_id,&(request.artifact_index as i32)]).await?;
        let (grant_id, asset_id, object_key, existing_state, live) = if let Some(existing) =
            existing
        {
            ensure!(
                existing.get::<_, &str>(2) == request.sha256
                    && existing.get::<_, i64>(3) == request.bytes as i64
                    && existing.get::<_, &str>(4) == workload
                    && existing.get::<_, &str>(5) == request.format,
                "artifact retry changed immutable content"
            );
            (
                existing.get::<_, String>(0),
                existing.get::<_, String>(1),
                existing.get::<_, String>(6),
                existing.get::<_, String>(7),
                existing.get::<_, bool>(8),
            )
        } else {
            enforce_quota(&transaction, &user_id, daily, request.bytes as i64, None).await?;
            let grant_id = protocol::identifier();
            let asset_id = protocol::identifier();
            let object_key = format!("forest/{}/{}", protocol::token_hash(&user_id), asset_id);
            transaction.execute("INSERT INTO media_upload_grants(id,asset_id,job_id,attempt_id,worker_id,session_id,user_id,workload,resource_type,format,object_key,sha256,bytes,artifact_index,state,expires_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$8,$9,$10,$11,$12,$13,'authorized',now()+interval '15 minutes')", &[&grant_id,&asset_id,&request.job_id,&request.attempt_id,&worker,&session,&user_id,&workload,&request.format,&object_key,&request.sha256,&(request.bytes as i64),&(request.artifact_index as i32)]).await?;
            (
                grant_id,
                asset_id,
                object_key,
                "authorized".to_owned(),
                true,
            )
        };
        ensure!(existing_state != "settled", "media grant already settled");
        enforce_quota(
            &transaction,
            &user_id,
            daily,
            request.bytes as i64,
            Some(&grant_id),
        )
        .await?;
        if existing_state == "expired" || !live {
            enforce_quota(
                &transaction,
                &user_id,
                daily,
                request.bytes as i64,
                Some(&grant_id),
            )
            .await?;
            transaction.execute("UPDATE media_upload_grants SET state='authorized',expires_at=now()+interval '15 minutes' WHERE id=$1", &[&grant_id]).await?;
        }
        transaction
            .execute(
                "UPDATE media_upload_grants SET expires_at=now()+interval '15 minutes' WHERE id=$1",
                &[&grant_id],
            )
            .await?;
        let target =
            storage.authorize_put(&object_key, request.bytes, &request.sha256, content_type)?;
        let row = json!({"id":grant_id,"asset_id":asset_id});
        transaction.commit().await?;
        Ok((row, target))
    }

    async fn verify_media_grant(
        &self,
        storage: &S3Storage,
        worker: &str,
        session: &str,
        token: &str,
        grant_id: &str,
    ) -> Result<Value> {
        ensure!(grant_id.len() <= 128, "Invalid media grant");
        let details = {
            let mut connection = self.pool()?.acquire().await?;
            let tx = connection.client_mut().transaction().await?;
            super::store::guard(&tx, &self.owner).await?;
            authenticate_worker(&tx, &self.owner, worker, session, token).await?;
            let row=tx.query_opt("SELECT g.object_key,g.bytes,g.sha256,g.asset_id,g.format FROM media_upload_grants g JOIN job_attempts a ON a.attempt_id=g.attempt_id JOIN jobs j ON j.id=g.job_id JOIN resource_leases l ON l.attempt_id=a.attempt_id WHERE g.id=$1 AND g.worker_id=$2 AND g.session_id=$3 AND g.state IN ('authorized','verified') AND g.expires_at>now() AND a.status='RUNNING' AND j.status='RUNNING' AND NOT j.cancel_requested AND j.deadline_at>now() AND l.released_at IS NULL AND l.expires_at>now()", &[&grant_id,&worker,&session]).await?.context("media grant expired or unavailable")?;
            tx.commit().await?;
            row
        };
        let object_key: &str = details.get(0);
        let bytes: i64 = details.get(1);
        let sha: &str = details.get(2);
        let asset_id: String = details.get(3);
        let etag = storage
            .verify_remote(object_key, bytes as u64, sha, details.get(4))
            .await?;
        let mut connection = self.pool()?.acquire().await?;
        let transaction = connection.client_mut().transaction().await?;
        super::store::guard(&transaction, &self.owner).await?;
        transaction.query_opt("SELECT j.id FROM jobs j JOIN media_upload_grants g ON g.job_id=j.id WHERE g.id=$1 AND g.worker_id=$2 AND g.session_id=$3 FOR UPDATE OF j", &[&grant_id,&worker,&session]).await?.context("media grant unavailable")?;
        authenticate_worker(&transaction, &self.owner, worker, session, token).await?;
        let valid=transaction.query_opt("SELECT g.state FROM media_upload_grants g JOIN jobs j ON j.id=g.job_id JOIN job_attempts a ON a.attempt_id=g.attempt_id JOIN resource_leases l ON l.attempt_id=a.attempt_id WHERE g.id=$1 AND g.worker_id=$2 AND g.session_id=$3 AND g.expires_at>now() AND g.state IN ('authorized','verified') AND j.deadline_at>now() AND a.status='RUNNING' AND j.status='RUNNING' AND NOT j.cancel_requested AND l.released_at IS NULL AND l.expires_at>now() FOR UPDATE OF g,a,l", &[&grant_id,&worker,&session]).await?.context("attempt ended before upload confirmation")?;
        if valid.get::<_, &str>(0) != "verified" {
            transaction.execute("UPDATE media_upload_grants SET state='verified',verified_at=now(),remote_etag=$2 WHERE id=$1", &[&grant_id,&etag]).await?;
        }
        transaction.commit().await?;
        Ok(json!({"grant_id":grant_id,"asset_id":asset_id,"durable":true}))
    }
}

async fn authenticate_worker(
    tx: &Transaction<'_>,
    owner: &str,
    worker: &str,
    session: &str,
    token: &str,
) -> Result<()> {
    super::store::session_guard(tx, owner, worker, session, true).await?;
    let hash = protocol::token_hash(token);
    let row=tx.query_opt("SELECT c.token_hash FROM worker_sessions s JOIN workers w ON w.id=s.worker_id JOIN worker_credentials c ON c.id=s.credential_id WHERE s.worker_id=$1 AND s.session_id=$2 AND s.status='active' AND s.registered AND w.active_session_id=s.session_id AND c.revoked_at IS NULL", &[&worker,&session]).await?.context("stale worker session")?;
    ensure!(
        crate::auth::constant_time_eq(hash.as_bytes(), row.get::<_, &str>(0).as_bytes()),
        "invalid worker credential"
    );
    Ok(())
}

fn media_quota(policy: &Value) -> Result<i64> {
    let Some(value) = policy.get("daily_media_bytes") else {
        return Ok(1_073_741_824);
    };
    let value = value
        .as_i64()
        .context("daily_media_bytes must be a nonnegative integer")?;
    ensure!(
        value >= 0 && value <= (1i64 << 50),
        "daily_media_bytes outside supported range"
    );
    Ok(value)
}

async fn enforce_quota(
    tx: &Transaction<'_>,
    owner: &str,
    daily: i64,
    additional: i64,
    exclude: Option<&str>,
) -> Result<()> {
    let used:i64=tx.query_one("SELECT COALESCE(sum(bytes),0)::bigint FROM media_assets WHERE user_id=$1 AND created_at >= (date_trunc('day',now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC')", &[&owner]).await?.get(0);
    let reserved:i64=tx.query_one("SELECT COALESCE(sum(g.bytes),0)::bigint FROM media_upload_grants g JOIN job_attempts a ON a.attempt_id=g.attempt_id JOIN jobs j ON j.id=g.job_id JOIN resource_leases l ON l.attempt_id=a.attempt_id WHERE g.user_id=$1 AND g.state IN ('authorized','verified') AND g.expires_at>now() AND a.status='RUNNING' AND j.status='RUNNING' AND NOT j.cancel_requested AND j.deadline_at>now() AND l.released_at IS NULL AND l.expires_at>now() AND ($2::text IS NULL OR g.id<>$2)", &[&owner,&exclude]).await?.get(0);
    ensure!(
        daily > 0 && used.saturating_add(reserved).saturating_add(additional) <= daily,
        "daily media quota exceeded"
    );
    Ok(())
}

pub(crate) async fn settle_job_media(
    tx: &Transaction<'_>,
    job: &str,
    attempt: &str,
    worker: &str,
    session: &str,
    workload: &str,
    result: &mut Value,
) -> Result<()> {
    if matches!(workload, "image" | "video" | "audio") {
        ensure!(
            result
                .as_object()
                .is_some_and(|object| object.len() == 1 && object.contains_key("media")),
            "media completion accepts only verified receipt references"
        );
    }
    let grants = result
        .get("media")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    ensure!(grants.len() <= 32, "too many media outputs");
    if matches!(workload, "image" | "video" | "audio") {
        ensure!(
            !grants.is_empty(),
            "media job completed without verified outputs"
        );
    } else {
        ensure!(grants.is_empty(), "non-media job returned media outputs");
    }
    if grants.is_empty() {
        return Ok(());
    }
    let profile = tx.query_one("SELECT m.runtime,j.request_json::text FROM jobs j JOIN model_versions m ON m.model_id=j.model_id AND m.version=j.model_version WHERE j.id=$1", &[&job]).await?;
    if profile.get::<_, &str>(0) == "openai-compatible" {
        let request: Value = serde_json::from_str(profile.get(1))?;
        let expected = if workload == "image" {
            request["input"]["n"].as_u64().unwrap_or(1)
        } else {
            1
        };
        ensure!(
            grants.len() as u64 == expected && grants.len() <= 4,
            "Endpoint durable output count mismatch"
        );
    }
    let owner: String = tx
        .query_one("SELECT user_id FROM jobs WHERE id=$1", &[&job])
        .await?
        .get(0);
    let policy: String = tx
        .query_one(
            "SELECT quota_policy_json::text FROM users WHERE id=$1 AND status='active' FOR UPDATE",
            &[&owner],
        )
        .await?
        .get(0);
    enforce_quota(
        tx,
        &owner,
        media_quota(&serde_json::from_str(&policy)?)?,
        0,
        None,
    )
    .await?;
    let mut assets = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for output in grants {
        ensure!(
            output
                .as_object()
                .is_some_and(|object| object.keys().all(|key| [
                    "grant_id",
                    "asset_id",
                    "resource_type",
                    "format",
                    "bytes"
                ]
                .contains(&key.as_str()))),
            "media receipt contains unexpected data"
        );
        let id = output["grant_id"]
            .as_str()
            .filter(|id| !id.is_empty() && id.len() <= 128)
            .context("missing verified media grant")?;
        ensure!(seen.insert(id.to_owned()), "duplicate media receipt");
        let row=tx.query_opt("SELECT asset_id,user_id,workload,resource_type,format,bytes,object_key,state FROM media_upload_grants WHERE id=$1 AND job_id=$2 AND attempt_id=$3 AND worker_id=$4 AND session_id=$5 AND expires_at>now() FOR UPDATE", &[&id,&job,&attempt,&worker,&session]).await?.context("media receipt does not belong to active attempt")?;
        ensure!(
            row.get::<_, &str>(7) == "verified" && row.get::<_, &str>(2) == workload,
            "media receipt is unverified or mismatched"
        );
        let asset_id: String = row.get(0);
        let owner: String = row.get(1);
        let kind: String = row.get(2);
        let resource: String = row.get(3);
        let format: String = row.get(4);
        let bytes: i64 = row.get(5);
        let object_key: String = row.get(6);
        tx.execute("INSERT INTO media_assets(id,job_id,worker_id,user_id,workload,provider,public_id,resource_type,format,bytes,delivery_meta_json) VALUES($1,$2,$3,$4,$5,'s3',$6,$7,$8,$9,$10::text::jsonb) ON CONFLICT(id) DO NOTHING", &[&asset_id,&job,&worker,&owner,&kind,&object_key,&resource,&format,&bytes,&json!({"verified":true}).to_string()]).await?;
        tx.execute("UPDATE media_upload_grants SET state='settled',settled_at=now() WHERE id=$1 AND state='verified'", &[&id]).await?;
        assets.push(json!({"id":asset_id,"resource_type":resource,"format":format,"bytes":bytes,"url":format!("/v1/media/{asset_id}")}));
    }
    tx.execute("UPDATE media_upload_grants SET state='expired',expires_at=now() WHERE attempt_id=$1 AND state IN ('authorized','verified')", &[&attempt]).await?;
    let data = assets
        .iter()
        .map(|asset| json!({"url":asset["url"]}))
        .collect::<Vec<_>>();
    *result = json!({"media_assets":assets,"created":chrono::Utc::now().timestamp(),"data":data});
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn media_quota_defaults_and_rejects_malformed_values() {
        assert_eq!(media_quota(&json!({})).unwrap(), 1_073_741_824);
        assert_eq!(media_quota(&json!({"daily_media_bytes":0})).unwrap(), 0);
        for value in [
            json!({"daily_media_bytes":-1}),
            json!({"daily_media_bytes":"unlimited"}),
            json!({"daily_media_bytes":1.5}),
            json!({"daily_media_bytes":1i64<<51}),
        ] {
            assert!(media_quota(&value).is_err());
        }
    }
}

#[cfg(test)]
#[path = "media_tests.rs"]
pub(super) mod integration_tests;

#[cfg(test)]
#[path = "media_gateway_tests.rs"]
mod gateway_tests;

/// Return standard speech bytes only after the durable artifact has settled to this owner/job.
pub(crate) async fn audio_response(
    cluster: &Cluster,
    actor: &str,
    result: &Value,
    job: &str,
    storage: Option<S3Storage>,
) -> Result<Response> {
    let storage = storage.map(Ok).unwrap_or_else(S3Storage::from_env)?;
    let assets = result["media_assets"]
        .as_array()
        .context("Audio asset missing")?;
    ensure!(
        assets.len() == 1,
        "Speech requires one durable audio output"
    );
    let asset = assets[0]["id"]
        .as_str()
        .context("Audio asset identity missing")?;
    let connection = cluster.pool()?.acquire().await?;
    let row = connection.client().query_opt("SELECT g.object_key,a.bytes,a.format,g.sha256 FROM media_assets a JOIN media_upload_grants g ON g.asset_id=a.id WHERE a.id=$1 AND a.user_id=$2 AND a.job_id=$3 AND a.workload='audio' AND g.state='settled' AND (a.expires_at IS NULL OR a.expires_at>now()) AND EXISTS(SELECT 1 FROM users WHERE id=$2 AND status='active')", &[&asset,&actor,&job]).await?.context("Audio asset not found or not authorized")?;
    let format: &str = row.get(2);
    let bytes = storage
        .audio_bytes(row.get(0), row.get::<_, i64>(1) as u64, row.get(3), format)
        .await?;
    let mime = crate::media::audio::resolve_audio_content_type(Some(format));
    Ok((
        StatusCode::OK,
        [
            (axum::http::header::CONTENT_TYPE, mime),
            (axum::http::header::CACHE_CONTROL, "no-store"),
            (
                axum::http::header::HeaderName::from_static("x-forest-job-id"),
                job,
            ),
        ],
        bytes,
    )
        .into_response())
}
