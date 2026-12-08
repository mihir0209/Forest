use super::gateway_request::{boundary, endpoint, normalize};
pub(crate) use super::gateway_request::{identity, policy};
use super::{Cluster, api, gateway_stream::Adapter, scheduler::execution_vram};
use crate::routes::AppState;
use axum::{
    Extension, Json,
    body::{Body, to_bytes},
    extract::State,
    http::{HeaderMap, Method, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response, Sse, sse::KeepAlive},
};
use serde_json::{Value, json};
use std::{convert::Infallible, sync::Arc, time::Duration};

pub async fn bridge(
    state: State<AppState>,
    cluster: Extension<Arc<Cluster>>,
    request: axum::http::Request<Body>,
    next: Next,
) -> Response {
    let path = request
        .uri()
        .path()
        .strip_prefix("/api")
        .unwrap_or(request.uri().path());
    let cluster_gemini = path.strip_prefix("/v1beta/models/").is_some_and(|path| {
        percent_encoding::percent_decode_str(path)
            .decode_utf8()
            .is_ok_and(|path| path.starts_with("cluster/"))
    });
    let response = bridge_inner(state, cluster, request, next).await;
    if !cluster_gemini || response.status().is_success() {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    let bytes = to_bytes(body, 65_536).await.unwrap_or_default();
    let value: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    let message = value
        .pointer("/error/message")
        .and_then(Value::as_str)
        .unwrap_or("Cluster Gemini request failed");
    let status = match parts.status {
        StatusCode::UNAUTHORIZED => "UNAUTHENTICATED",
        StatusCode::FORBIDDEN => "PERMISSION_DENIED",
        StatusCode::NOT_FOUND => "NOT_FOUND",
        StatusCode::TOO_MANY_REQUESTS => "RESOURCE_EXHAUSTED",
        StatusCode::BAD_REQUEST | StatusCode::PAYLOAD_TOO_LARGE => "INVALID_ARGUMENT",
        StatusCode::CONFLICT => "FAILED_PRECONDITION",
        _ => "UNAVAILABLE",
    };
    let body = json!({"error":{"code":parts.status.as_u16(),"status":status,"message":message}});
    parts.headers.remove(header::CONTENT_LENGTH);
    parts
        .headers
        .insert(header::CONTENT_TYPE, "application/json".parse().unwrap());
    Response::from_parts(parts, Body::from(body.to_string()))
}

async fn bridge_inner(
    State(state): State<AppState>,
    Extension(cluster): Extension<Arc<Cluster>>,
    request: axum::http::Request<Body>,
    next: Next,
) -> Response {
    let storage = request
        .extensions()
        .get::<super::media_storage::S3Storage>()
        .cloned();
    let path = request.uri().path().to_owned();
    if request.method() == Method::GET && ["/v1/models", "/api/v1/models"].contains(&path.as_str())
    {
        let headers = request.headers().clone();
        let response = next.run(request).await;
        if response.status() != StatusCode::OK || cluster.pool.is_none() {
            return response;
        }
        let key = match state
            .db
            .get_api_key_by_key(&crate::auth::extract_api_key(&headers).unwrap_or_default())
        {
            Ok(Some(key)) => key,
            _ => return api::failure(StatusCode::UNAUTHORIZED, "authentication required"),
        };
        let catalogue = match cluster.catalogue().await {
            Ok(models) => models,
            Err(error) => return api::error(error),
        };
        let (mut response_parts, response_body) = response.into_parts();
        let bytes = match to_bytes(response_body, 16_777_216).await {
            Ok(bytes) => bytes,
            Err(_) => return api::failure(StatusCode::BAD_GATEWAY, "invalid model catalogue"),
        };
        let mut body: Value = match serde_json::from_slice(&bytes) {
            Ok(body) => body,
            Err(_) => return api::failure(StatusCode::BAD_GATEWAY, "invalid model catalogue"),
        };
        if let Some(models) = body["data"].as_array_mut() {
            models.retain(|model| {
                !model["id"]
                    .as_str()
                    .is_some_and(|id| id.starts_with("cluster/"))
            });
            models.extend(catalogue.into_iter().filter(|model| {
                policy(
                    &state,
                    &key,
                    model["id"].as_str().unwrap_or_default(),
                    "/v1/models",
                )
                .is_ok()
            }));
        }
        response_parts.headers.remove(header::CONTENT_LENGTH);
        return Response::from_parts(response_parts, Body::from(body.to_string()));
    }
    if request.method() == Method::GET {
        let normalized = path.strip_prefix("/api").unwrap_or(&path);
        if let Some(id) = normalized
            .strip_prefix("/v1/videos/forest-")
            .or_else(|| normalized.strip_prefix("/videos/forest-"))
        {
            return poll_video(&state, &cluster, request.headers(), id).await;
        }
    }
    let Some(endpoint) = endpoint(&path).filter(|_| request.method() == Method::POST) else {
        return next.run(request).await;
    };
    let (mut parts, body) = request.into_parts();
    let limit = crate::routes::resolve_max_body_limit(&state.config).unwrap_or(usize::MAX);
    let bytes = match to_bytes(body, limit).await {
        Ok(bytes) => bytes,
        Err(_) => return (StatusCode::PAYLOAD_TOO_LARGE, "request body too large").into_response(),
    };
    let mut raw: Value = match serde_json::from_slice(&bytes) {
        Ok(raw) => raw,
        Err(_) => {
            return next
                .run(axum::http::Request::from_parts(parts, Body::from(bytes)))
                .await;
        }
    };
    let gemini = if endpoint == "/v1beta/models" {
        let path = path
            .strip_prefix("/api")
            .unwrap_or(&path)
            .strip_prefix("/v1beta/models/")
            .unwrap_or_default();
        let decoded = percent_encoding::percent_decode_str(path).decode_utf8();
        let cluster_path = decoded
            .as_ref()
            .is_ok_and(|path| path.starts_with("cluster/"));
        match decoded
            .ok()
            .and_then(|path| crate::v1beta::parse_gemini_model_action(&path).ok())
        {
            Some(parsed) => Some(parsed),
            None if cluster_path => {
                return api::failure(StatusCode::BAD_REQUEST, "invalid cluster Gemini action");
            }
            None => {
                return next
                    .run(axum::http::Request::from_parts(parts, Body::from(bytes)))
                    .await;
            }
        }
    } else {
        None
    };
    let model = gemini
        .as_ref()
        .map(|(model, _)| model.as_str())
        .unwrap_or_else(|| raw["model"].as_str().unwrap_or_default())
        .to_owned();
    let model = model.as_str();
    let owned = model.starts_with("cluster/");
    if !owned {
        return next
            .run(axum::http::Request::from_parts(parts, Body::from(bytes)))
            .await;
    }
    if let Some((_, action)) = &gemini {
        if *action == crate::v1beta::GeminiAction::CountTokens {
            return api::failure(
                StatusCode::BAD_REQUEST,
                "cluster Gemini supports generateContent and streamGenerateContent",
            );
        }
        if !raw.is_object() {
            return api::failure(StatusCode::BAD_REQUEST, "Gemini request must be an object");
        }
        raw["model"] = json!(model);
        raw["stream"] = json!(*action == crate::v1beta::GeminiAction::StreamGenerateContent);
        if let Some(key) = crate::v1beta::extract_gemini_api_key(&parts.headers, &parts.uri) {
            if let Ok(value) = format!("Bearer {key}").parse() {
                parts.headers.insert(header::AUTHORIZATION, value);
            }
        }
    }
    let (actor, key) = match identity(&state, &parts.headers) {
        Ok(identity) => identity,
        Err(response) => return response,
    };
    if let Err(response) = boundary(&parts.headers, true) {
        return response;
    }
    if state.db.pg_backend().is_some()
        && super::security::check_boundary(
            &state.db,
            &state.config.jwt_secret,
            &parts.headers,
            true,
        )
        .is_err()
    {
        return api::failure(StatusCode::FORBIDDEN, "origin or CSRF forbidden");
    }
    if let Err(response) = state.rate_limiter.check_ip_headers(&parts.headers) {
        return response;
    }
    if let Some(key) = &key {
        let gemini_endpoint = gemini
            .as_ref()
            .map(|(_, action)| format!("/v1beta/models/{model}{}", action.as_suffix()));
        if let Err(response) = policy(
            &state,
            key,
            model,
            gemini_endpoint.as_deref().unwrap_or(endpoint),
        ) {
            return response;
        }
    }
    if !model.starts_with("cluster/") {
        return api::failure(
            StatusCode::BAD_REQUEST,
            "exact cluster identity required: cluster/<model_id>@<version>",
        );
    }
    if bytes.len() > 131_072 {
        return api::failure(StatusCode::PAYLOAD_TOO_LARGE, "cluster request too large");
    }
    let (model_id, version) = match model
        .strip_prefix("cluster/")
        .and_then(|model| model.rsplit_once('@'))
    {
        Some((id, version))
            if !id.is_empty() && id.len() <= 256 && !version.is_empty() && version.len() <= 256 =>
        {
            (id, version)
        }
        _ => {
            return api::failure(
                StatusCode::BAD_REQUEST,
                "exact cluster identity required: cluster/<model_id>@<version>",
            );
        }
    };
    let runtime = match cluster.model_runtime(model_id, version).await {
        Ok(runtime) => runtime,
        Err(error) => return api::error(error),
    };
    let (input, format, workload, streaming) = match normalize(endpoint, raw.clone(), &runtime) {
        Ok(value) => value,
        Err(error) => return api::failure(StatusCode::BAD_REQUEST, &error),
    };
    let media_ready = storage.is_some() || super::media_storage::S3Storage::from_env().is_ok();
    let query_format = parts.uri.query().and_then(|query| {
        url::form_urlencoded::parse(query.as_bytes())
            .find(|(key, _)| key == "response_format")
            .map(|(_, value)| value.into_owned())
    });
    let binary_image = workload == "image"
        && crate::media::images::is_binary_output_requested(
            raw["response_format"].as_str(),
            query_format.as_deref(),
            parts
                .headers
                .get(header::ACCEPT)
                .and_then(|value| value.to_str().ok()),
        );
    if binary_image {
        return api::failure(
            StatusCode::BAD_REQUEST,
            "cluster images require JSON media references",
        );
    }
    let estimate = (input.to_string().len() / 4).max(10) as u64;
    if let Err(response) = state.rate_limiter.check_model_rate_limit(model, estimate) {
        return response;
    }
    let request =
        json!({"model_id":model_id,"model_version":version,"workload":workload,"input":input});
    let resume = parts
        .headers
        .get("x-forest-job-id")
        .and_then(|value| value.to_str().ok());
    let job = if let Some(id) = resume {
        match cluster.job(&actor, id).await {
            Ok(job) if job["request_json"] == request => job,
            Ok(_) => {
                return api::failure(StatusCode::CONFLICT, "resume request does not match job");
            }
            Err(error) => return api::error(error),
        }
    } else {
        if parts.headers.contains_key("last-event-id") {
            return api::failure(StatusCode::BAD_REQUEST, "resume requires X-Forest-Job-Id");
        }
        let idempotency = match parts
            .headers
            .get("idempotency-key")
            .map(|value| value.to_str())
            .transpose()
        {
            Ok(value) => value,
            Err(_) => return api::failure(StatusCode::BAD_REQUEST, "invalid idempotency key"),
        };
        match cluster
            .submit_guarded(&actor, idempotency, &request, key.as_ref(), media_ready)
            .await
        {
            Ok(job) => job,
            Err(error) => return api::error(error),
        }
    };
    let id = job["id"].as_str().unwrap_or_default().to_owned();
    if workload == "video" {
        return (
            StatusCode::ACCEPTED,
            [
                (header::CACHE_CONTROL, "no-store"),
                (
                    header::HeaderName::from_static("x-forest-job-id"),
                    id.as_str(),
                ),
            ],
            Json(video_handle(&job)),
        )
            .into_response();
    }
    let mut response = if streaming {
        let cursor = match cursor(
            &parts.headers,
            &cluster,
            &id,
            Adapter::new(format.clone(), model),
        )
        .await
        {
            Ok(cursor) => cursor,
            Err(response) => return response,
        };
        stream(
            cluster,
            actor,
            id.clone(),
            Adapter::new(format, model),
            cursor,
        )
    } else {
        match wait(&cluster, &actor, &id).await {
            Ok(mut result) => {
                if workload == "audio" {
                    return super::media::audio_response(&cluster, &actor, &result, &id, storage)
                        .await
                        .unwrap_or_else(api::error);
                }
                if matches!(workload, "text" | "embedding") {
                    if !result.is_object() {
                        return api::failure(StatusCode::BAD_GATEWAY, "invalid worker completion");
                    }
                    result["model"] = json!(model);
                }
                match format.result(result) {
                    Ok(result) => Json(result).into_response(),
                    Err(error) => api::failure(StatusCode::BAD_GATEWAY, &error),
                }
            }
            Err(error) => api::error(error),
        }
    };
    response
        .headers_mut()
        .insert("x-forest-job-id", id.parse().unwrap());
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
    response
}

impl Cluster {
    async fn model_runtime(&self, model_id: &str, version: &str) -> anyhow::Result<String> {
        let connection = self.pool()?.acquire().await?;
        let row = connection.client().query_opt(
            "SELECT runtime FROM model_versions WHERE model_id=$1 AND version=$2 AND NOT deprecated",
            &[&model_id, &version],
        ).await?;
        Ok(row.map(|row| row.get(0)).unwrap_or_default())
    }

    pub(crate) async fn catalogue(&self) -> anyhow::Result<Vec<Value>> {
        let pool = self
            .pool
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("cluster requires PostgreSQL"))?;
        let connection = pool.acquire().await?;
        let rows = connection.client().query("SELECT model_id,version,workload,manifest_json::text,min_vram_mb,min_disk_bytes,runtime FROM model_versions WHERE NOT deprecated ORDER BY model_id,version", &[]).await?;
        let mut models = Vec::new();
        for row in rows {
            if row.get::<_, &str>(2) == "embedding"
                && !["llama.cpp", "openai-compatible"].contains(&row.get::<_, &str>(6))
            {
                continue;
            }
            let manifest: Value = serde_json::from_str(row.get(3))?;
            let cold_vram = if row.get::<_, &str>(6) == "openai-compatible" {
                0
            } else {
                row.get::<_, i64>(4).max(1)
            };
            let Ok(execution_vram) = execution_vram(&manifest, cold_vram) else {
                continue;
            };
            let available: bool = connection.client().query_one("SELECT EXISTS(SELECT 1 FROM worker_models m JOIN workers w ON w.id=m.worker_id JOIN worker_sessions s ON s.session_id=w.active_session_id JOIN worker_credentials c ON c.id=s.credential_id JOIN cluster_master a ON a.singleton AND a.owner_id=s.master_id AND a.renewed_at>now()-interval '20 seconds' WHERE m.model_id=$1 AND m.version=$2 AND m.state='active' AND m.verified_at IS NOT NULL AND w.status='online' AND w.runtime_healthy AND NOT w.drained AND w.last_heartbeat_at>now()-interval '20 seconds' AND s.status='active' AND s.registered AND c.revoked_at IS NULL AND w.disk_free_bytes >= $3::bigint AND w.capacity > COALESCE((SELECT sum(l.slots_reserved) FROM resource_leases l WHERE l.worker_id=w.id AND l.released_at IS NULL AND l.expires_at>now()),0) AND w.vram_free_mb-COALESCE((SELECT sum(l.vram_mb_reserved) FROM resource_leases l WHERE l.worker_id=w.id AND l.released_at IS NULL AND l.expires_at>now()),0) >= CASE WHEN m.is_loaded THEN $4::bigint ELSE $5::bigint END AND NOT EXISTS(SELECT 1 FROM deployment_targets t WHERE t.worker_id=w.id AND t.status='RUNNING'))", &[&row.get::<_, &str>(0),&row.get::<_, &str>(1),&row.get::<_, i64>(5),&execution_vram,&cold_vram]).await?.get(0);
            let inventory = connection.client().query("SELECT m.worker_id FROM worker_models m WHERE m.model_id=$1 AND m.version=$2 AND m.state='active' AND m.verified_at IS NOT NULL ORDER BY m.worker_id", &[&row.get::<_, &str>(0),&row.get::<_, &str>(1)]).await?;
            let worker_ids: Vec<String> = inventory.iter().map(|entry| entry.get(0)).collect();
            let media_ready = !matches!(row.get::<_, &str>(2), "image" | "video" | "audio") || super::media_storage::S3Storage::from_env().is_ok();
            let reason = if !media_ready { "media_storage_unavailable" } else if available { "ready" } else if worker_ids.is_empty() { "no_verified_worker" } else { "workers_offline_busy_or_ineligible" };
            models.push(json!({"id":format!("cluster/{}@{}",row.get::<_, &str>(0),row.get::<_, &str>(1)),"object":"model","owned_by":"cluster","model_id":row.get::<_, &str>(0),"version":row.get::<_, &str>(1),"workload":row.get::<_, &str>(2),"capabilities":manifest["endpoint_profile"]["capabilities"],"runtime":row.get::<_, &str>(6),"runtime_version":manifest["runtime_version"],"upstream_model":manifest["endpoint_profile"]["upstream_model"],"response_models":manifest["endpoint_profile"]["response_models"],"profile_sha256":manifest["endpoint_profile"]["profile_sha256"],"files":manifest["files"],"worker_ids":worker_ids,"available":available && media_ready,"availability_reason":reason}));
        }
        Ok(models)
    }
}

async fn wait(cluster: &Cluster, actor: &str, id: &str) -> anyhow::Result<Value> {
    let mut notifications = cluster.events_tx.subscribe();
    loop {
        let job = cluster.job(actor, id).await?;
        match job["status"].as_str().unwrap_or_default() {
            "SUCCEEDED" => return Ok(job["result_json"].clone()),
            "FAILED" => anyhow::bail!("cluster job failed"),
            "CANCELLED" => anyhow::bail!("cluster job cancelled"),
            _ => (),
        }
        tokio::select! { _ = notifications.recv() => (), _ = tokio::time::sleep(Duration::from_millis(100)) => () }
    }
}

async fn cursor(
    headers: &HeaderMap,
    cluster: &Cluster,
    job: &str,
    mut adapter: Adapter,
) -> Result<Option<(i64, usize)>, Response> {
    let Some(cursor) = headers.get("last-event-id") else {
        return Ok(None);
    };
    let parsed = cursor
        .to_str()
        .ok()
        .and_then(|value| value.split_once(':'))
        .and_then(|(id, index)| Some((id.parse::<i64>().ok()?, index.parse::<usize>().ok()?)));
    let Some((id, index)) = parsed.filter(|(id, index)| *id > 0 && *index < 65536) else {
        return Err(api::failure(
            StatusCode::BAD_REQUEST,
            "invalid Last-Event-ID",
        ));
    };
    let result = async {
        let mut after = 0;
        loop {
            let rows = cluster.events(job, after).await?;
            if rows.is_empty() {
                return Ok::<_, anyhow::Error>(false);
            }
            for row in rows {
                after = row["id"].as_i64().unwrap_or(after);
                if after > id {
                    return Ok(false);
                }
                let events = adapter.durable(
                    row["event_type"].as_str().unwrap_or_default(),
                    &row["payload_json"],
                );
                if after == id {
                    return Ok(index < events.len());
                }
            }
        }
    }
    .await;
    match result {
        Ok(true) => Ok(Some((id, index))),
        Ok(false) => Err(api::failure(
            StatusCode::BAD_REQUEST,
            "cursor does not belong to job",
        )),
        Err(error) => Err(api::error(error)),
    }
}

fn stream(
    cluster: Arc<Cluster>,
    actor: String,
    id: String,
    mut adapter: Adapter,
    after: Option<(i64, usize)>,
) -> Response {
    let mut notifications = cluster.events_tx.subscribe();
    let output = async_stream::stream! {
        let mut cursor = 0;
        loop {
            let rows = match cluster.events(&id, cursor).await {
                Ok(rows) => rows,
                Err(_) => { for event in adapter.failure("cluster_unavailable") { yield Ok::<_, Infallible>(event); } break; }
            };
            let empty = rows.is_empty();
            let mut terminal = false;
            for row in rows {
                cursor = row["id"].as_i64().unwrap_or(cursor);
                let kind = row["event_type"].as_str().unwrap_or_default();
                let payload = &row["payload_json"];
                let events = adapter.durable(kind, payload);
                let visible_reset = kind == "reset" && !events.is_empty() && after.is_none_or(|after| (cursor, events.len()-1) > after);
                for (index,event) in events.into_iter().enumerate() {
                    if after.is_none_or(|after| (cursor,index) > after) { yield Ok::<_, Infallible>(event.id(format!("{cursor}:{index}"))); }
                }
                terminal |= kind == "complete" || kind == "error" || payload["status"] == "FAILED" || payload["status"] == "CANCELLED" || visible_reset;
                if terminal { break; }
            }
            if terminal { break; }
            if !empty { continue; }
            match cluster.job(&actor, &id).await {
                Ok(job) if ["FAILED", "CANCELLED"].contains(&job["status"].as_str().unwrap_or_default()) => { for event in adapter.failure("job_terminated") { yield Ok(event); } break; },
                Err(_) => { for event in adapter.failure("cluster_unavailable") { yield Ok(event); } break; },
                _ => (),
            }
            tokio::select! { _ = notifications.recv() => (), _ = tokio::time::sleep(Duration::from_millis(100)) => () }
        }
    };
    Sse::new(output)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(10)))
        .into_response()
}

fn video_handle(job: &Value) -> Value {
    let status = match job["status"].as_str().unwrap_or_default() {
        "SUCCEEDED" => "completed",
        "FAILED" => "failed",
        "CANCELLED" => "cancelled",
        "RUNNING" | "RESERVED" => "processing",
        _ => "queued",
    };
    json!({"id":format!("forest-{}",job["id"].as_str().unwrap_or_default()),"object":"video","status":status,"model":format!("cluster/{}@{}",job["model_id"].as_str().unwrap_or_default(),job["model_version"].as_str().unwrap_or_default()),"result":job["result_json"],"error":job["error_json"]})
}

async fn poll_video(
    state: &AppState,
    cluster: &Cluster,
    headers: &HeaderMap,
    id: &str,
) -> Response {
    let (actor, key) = match identity(state, headers) {
        Ok(identity) => identity,
        Err(response) => return response,
    };
    if let Err(response) = boundary(headers, false) {
        return response;
    }
    let job = match cluster.job(&actor, id).await {
        Ok(job) if job["workload"] == "video" => job,
        Ok(_) => return api::failure(StatusCode::NOT_FOUND, "job not found"),
        Err(error) => return api::error(error),
    };
    let handle = video_handle(&job);
    if let Some(key) = key {
        let endpoint = match job
            .pointer("/request_json/input/operation")
            .and_then(Value::as_str)
        {
            Some("edits") => "/v1/videos/edits",
            Some("extensions") => "/v1/videos/extensions",
            _ => "/v1/videos/generations",
        };
        if let Err(response) = policy(state, &key, handle["model"].as_str().unwrap(), endpoint) {
            return response;
        }
    }
    ([(header::CACHE_CONTROL, "no-store")], Json(handle)).into_response()
}
