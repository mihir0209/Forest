use super::Cluster;
use crate::routes::AppState;
use axum::{
    Extension, Json, Router,
    body::Body,
    extract::{DefaultBodyLimit, Path, State},
    http::{HeaderMap, Method, StatusCode, header},
    middleware::{self, Next},
    response::{
        IntoResponse, Response, Sse,
        sse::{Event, KeepAlive},
    },
    routing::{get, post},
};
use serde_json::{Value, json};
use std::{convert::Infallible, sync::Arc, time::Duration};

pub fn router(state: AppState, cluster: Arc<Cluster>) -> Router {
    Router::new()
        .merge(super::security_api::router())
        .merge(super::telegram::router())
        .merge(super::telegram_setup::router())
        .merge(super::lifecycle_api::router())
        .merge(super::packages_api::router())
        .merge(super::media::router())
        .route("/ready", get(ready))
        .route("/api/cluster/models", get(cluster_models))
        .route("/v1/admin/workers", get(workers))
        .route("/v1/admin/workers/enroll", post(enroll))
        .route("/v1/admin/workers/{id}", get(worker))
        .route("/v1/admin/workers/{id}/revoke", post(revoke))
        .route("/v1/jobs", post(submit).get(jobs))
        .route("/v1/jobs/{id}", get(job))
        .route("/v1/jobs/{id}/events", get(events))
        .route("/v1/jobs/{id}/cancel", post(cancel))
        .route("/ws/v1/workers", get(super::ws::upgrade))
        .layer(DefaultBodyLimit::max(2_500_000))
        .layer(middleware::from_fn_with_state(state.clone(), boundary))
        .layer(Extension(cluster))
        .with_state(state)
}

async fn cluster_models(
    State(state): State<AppState>,
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
) -> Response {
    if state.db.pg_backend().is_none() {
        return failure(
            StatusCode::SERVICE_UNAVAILABLE,
            "cluster catalogue unavailable",
        );
    }
    let actor = match super::security::authenticate(&state, &headers) {
        Ok(actor) if actor.session_hash.is_some() => actor,
        Ok(_) => return failure(StatusCode::UNAUTHORIZED, "persisted user session required"),
        Err(response) => return response,
    };
    if actor.role != "admin" && actor.role != "operator" && actor.role != "user" {
        return failure(
            StatusCode::FORBIDDEN,
            "cluster catalogue permission required",
        );
    }
    match cluster.catalogue().await {
        Ok(models) => Json(json!({"models":models})).into_response(),
        Err(err) => error(err),
    }
}

async fn boundary(
    State(state): State<AppState>,
    request: axum::http::Request<Body>,
    next: Next,
) -> Response {
    if state.db.pg_backend().is_some() {
        let mutation = !matches!(
            *request.method(),
            Method::GET | Method::HEAD | Method::OPTIONS
        );
        if super::security::check_request_boundary(
            &state.db,
            &state.config.jwt_secret,
            request.headers(),
            mutation,
            request.uri().path(),
        )
        .is_err()
        {
            return failure(StatusCode::FORBIDDEN, "origin or CSRF forbidden");
        }
        return next.run(request).await;
    }
    if let Some(origin) = request.headers().get(header::ORIGIN) {
        if !super::security::allowed_origin(request.headers(), origin.to_str().unwrap_or_default())
        {
            return failure(
                StatusCode::FORBIDDEN,
                "cross-origin cluster request forbidden",
            );
        }
    }
    if request.headers().contains_key(header::COOKIE)
        && !matches!(
            *request.method(),
            Method::GET | Method::HEAD | Method::OPTIONS
        )
        && !request.headers().contains_key(header::ORIGIN)
    {
        return failure(
            StatusCode::FORBIDDEN,
            "cookie mutation requires same-origin Origin",
        );
    }
    next.run(request).await
}

pub(crate) fn same_origin(headers: &HeaderMap, origin: &str) -> bool {
    let Ok(origin) = url::Url::parse(origin) else {
        return false;
    };
    if !["https", "http"].contains(&origin.scheme())
        || !origin.username().is_empty()
        || origin.password().is_some()
        || origin.path() != "/"
        || origin.query().is_some()
        || origin.fragment().is_some()
    {
        return false;
    }
    let Some(host) = headers
        .get(header::HOST)
        .and_then(|host| host.to_str().ok())
    else {
        return false;
    };
    let Ok(expected) = url::Url::parse(&format!("{}://{host}", origin.scheme())) else {
        return false;
    };
    origin.origin() == expected.origin()
}

pub(crate) fn failure(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({"error":message}))).into_response()
}
pub(crate) fn error(error: anyhow::Error) -> Response {
    if error.is::<super::store::MediaStorageUnavailable>() {
        return failure(StatusCode::SERVICE_UNAVAILABLE, "Configure approved media storage before submitting image, video, or speech generation.");
    }
    if error.is::<super::store::UnsupportedWorkload>() {
        return failure(
            StatusCode::BAD_REQUEST,
            "unsupported model workload or capability",
        );
    }
    if error.is::<tokio_postgres::Error>() {
        return failure(StatusCode::SERVICE_UNAVAILABLE, "cluster unavailable");
    }
    let message = error.to_string();
    if message == "cluster job failed" {
        return failure(StatusCode::BAD_GATEWAY, "cluster job failed");
    }
    if message == "cluster job cancelled" {
        return failure(StatusCode::CONFLICT, "cluster job cancelled");
    }
    if message == "user disabled" {
        return failure(StatusCode::FORBIDDEN, "cluster actor disabled");
    }
    let status = if message.contains("unavailable")
        || message.contains("recover")
        || message.contains("ownership")
        || message.contains("PostgreSQL")
    {
        StatusCode::SERVICE_UNAVAILABLE
    } else if message.contains("not found") {
        StatusCode::NOT_FOUND
    } else if message.contains("conflict") {
        StatusCode::CONFLICT
    } else if message.contains("quota") {
        StatusCode::TOO_MANY_REQUESTS
    } else {
        StatusCode::BAD_REQUEST
    };
    let public = match status {
        StatusCode::SERVICE_UNAVAILABLE => "cluster unavailable",
        StatusCode::NOT_FOUND => "not found",
        StatusCode::CONFLICT => "idempotency conflict",
        StatusCode::TOO_MANY_REQUESTS => "quota exceeded",
        _ => "invalid cluster request",
    };
    failure(status, public)
}

fn dashboard(headers: &HeaderMap, secret: &str) -> bool {
    use base64::Engine;
    let Some(token) = crate::auth::extract_session_token(headers) else {
        return false;
    };
    if secret.is_empty() || !crate::auth::verify_dashboard_jwt(&token, secret) {
        return false;
    }
    let parts: Vec<_> = token.split('.').collect();
    let decode = |part: &str| {
        base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(part)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
    };
    decode(parts[0]).is_some_and(|header| header["alg"] == "HS256")
        && decode(parts[1]).is_some_and(|payload| {
            payload["exp"]
                .as_i64()
                .is_some_and(|expiry| expiry > chrono::Utc::now().timestamp())
        })
}

pub(crate) fn admin(state: &AppState, headers: &HeaderMap) -> Result<String, Response> {
    if state.db.pg_backend().is_some() {
        let actor = super::security::authenticate(state, headers)?;
        return if actor.is_admin() {
            Ok(actor.id)
        } else {
            Err(failure(StatusCode::FORBIDDEN, "admin required"))
        };
    }
    if crate::auth::verify_admin_api_token(headers) {
        return Ok("admin:token".into());
    }
    if dashboard(headers, &state.config.jwt_secret) {
        return Ok("admin:dashboard".into());
    }
    Err(failure(
        StatusCode::UNAUTHORIZED,
        "authenticated admin required",
    ))
}

pub(crate) fn actor(state: &AppState, headers: &HeaderMap) -> Result<String, Response> {
    if state.db.pg_backend().is_some() {
        if let Ok(actor) = super::security::authenticate(state, headers) {
            return Ok(actor.id);
        }
    }
    if let Ok(actor) = admin(state, headers) {
        return Ok(actor);
    }
    let raw = crate::auth::extract_api_key(headers)
        .ok_or_else(|| failure(StatusCode::UNAUTHORIZED, "authentication required"))?;
    let key = state
        .db
        .get_api_key_by_key(&raw)
        .ok()
        .flatten()
        .ok_or_else(|| failure(StatusCode::UNAUTHORIZED, "invalid API key"))?;
    state
        .db
        .validate_key(&key)
        .map_err(|_| failure(StatusCode::UNAUTHORIZED, "invalid API key"))?;
    Ok(key
        .owner_ref
        .filter(|owner| !owner.is_empty())
        .map(|owner| format!("owner:{owner}"))
        .unwrap_or_else(|| format!("api-key:{}", key.id)))
}

pub(crate) fn fleet_reader(state: &AppState, headers: &HeaderMap) -> Result<(), Response> {
    if state.db.pg_backend().is_none() {
        return admin(state, headers).map(|_| ());
    }
    if super::security::authenticate(state, headers)?.can_read_fleet() {
        Ok(())
    } else {
        Err(failure(
            StatusCode::FORBIDDEN,
            "fleet read permission required",
        ))
    }
}

async fn ready(Extension(cluster): Extension<Arc<Cluster>>) -> Response {
    if !cluster.is_ready() {
        return failure(
            StatusCode::SERVICE_UNAVAILABLE,
            "cluster unavailable or recovering",
        );
    }
    let result = async {
        let connection = cluster.pool()?.acquire().await?;
        connection.client().simple_query("SELECT 1").await?;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    match result {
        Ok(()) => Json(json!({"ready":true})).into_response(),
        Err(_) => failure(
            StatusCode::SERVICE_UNAVAILABLE,
            "cluster database unavailable",
        ),
    }
}

async fn workers(
    State(state): State<AppState>,
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = fleet_reader(&state, &headers) {
        return response;
    }
    match cluster.workers(None).await {
        Ok(workers) => Json(json!({"workers":workers})).into_response(),
        Err(err) => error(err),
    }
}
async fn worker(
    State(state): State<AppState>,
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if let Err(response) = fleet_reader(&state, &headers) {
        return response;
    }
    match cluster.workers(Some(&id)).await {
        Ok(mut workers) => workers
            .pop()
            .map(|worker| Json(worker).into_response())
            .unwrap_or_else(|| failure(StatusCode::NOT_FOUND, "worker not found")),
        Err(err) => error(err),
    }
}
async fn enroll(
    State(state): State<AppState>,
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let actor = match admin(&state, &headers) {
        Ok(actor) => actor,
        Err(response) => return response,
    };
    match cluster
        .enroll(body["worker_id"].as_str().unwrap_or_default(), &actor)
        .await
    {
        Ok(token) => (
            StatusCode::CREATED,
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({"enrollment_token":token,"expires_in":900})),
        )
            .into_response(),
        Err(err) => error(err),
    }
}
async fn revoke(
    State(state): State<AppState>,
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let actor = match admin(&state, &headers) {
        Ok(actor) => actor,
        Err(response) => return response,
    };
    match cluster.revoke(&id, &actor).await {
        Ok(()) => Json(json!({"revoked":true})).into_response(),
        Err(err) => error(err),
    }
}
async fn submit(
    State(state): State<AppState>,
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
    storage: Option<Extension<super::media_storage::S3Storage>>,
    Json(request): Json<Value>,
) -> Response {
    let (actor, key) = match super::gateway::identity(&state, &headers) {
        Ok(identity) => identity,
        Err(response) => return response,
    };
    let media_ready = storage.is_some() || super::media_storage::S3Storage::from_env().is_ok();
    let model = format!(
        "cluster/{}@{}",
        request["model_id"].as_str().unwrap_or_default(),
        request["model_version"].as_str().unwrap_or_default()
    );
    if let Some(key) = &key {
        if let Err(response) = super::gateway::policy(&state, key, &model, "/v1/jobs") {
            return response;
        }
    }
    if let Err(response) = state.rate_limiter.check_model_rate_limit(
        &model,
        (request["input"].to_string().len() / 4).max(10) as u64,
    ) {
        return response;
    }
    if let Err(response) = state.rate_limiter.check_ip_headers(&headers) {
        return response;
    }
    let idempotency = match headers
        .get("idempotency-key")
        .map(|value| value.to_str())
        .transpose()
    {
        Ok(key) => key,
        Err(_) => return failure(StatusCode::BAD_REQUEST, "invalid idempotency key"),
    };
    match cluster
        .submit_guarded(&actor, idempotency, &request, key.as_ref(), media_ready)
        .await
    {
        Ok(job) => (StatusCode::ACCEPTED, Json(job)).into_response(),
        Err(err) => error(err),
    }
}
async fn jobs(
    State(state): State<AppState>,
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
) -> Response {
    let actor = match actor(&state, &headers) {
        Ok(actor) => actor,
        Err(response) => return response,
    };
    match cluster.jobs(&actor).await {
        Ok(jobs) => Json(json!({"jobs":jobs})).into_response(),
        Err(err) => error(err),
    }
}
async fn job(
    State(state): State<AppState>,
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let actor = match actor(&state, &headers) {
        Ok(actor) => actor,
        Err(response) => return response,
    };
    match cluster.job(&actor, &id).await {
        Ok(job) => Json(job).into_response(),
        Err(err) => error(err),
    }
}
async fn cancel(
    State(state): State<AppState>,
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let actor = match actor(&state, &headers) {
        Ok(actor) => actor,
        Err(response) => return response,
    };
    match cluster.cancel(&actor, &id).await {
        Ok(job) => Json(job).into_response(),
        Err(err) => error(err),
    }
}
async fn events(
    State(state): State<AppState>,
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let actor = match actor(&state, &headers) {
        Ok(actor) => actor,
        Err(response) => return response,
    };
    if let Err(err) = cluster.job(&actor, &id).await {
        return error(err);
    }
    let after = match headers.get("last-event-id").map(|value| {
        value
            .to_str()
            .ok()
            .and_then(|text| text.parse::<i64>().ok())
            .filter(|id| *id >= 0)
    }) {
        None => 0,
        Some(Some(id)) => id,
        _ => return failure(StatusCode::BAD_REQUEST, "invalid Last-Event-ID"),
    };
    if after > 0 {
        let check = async {
            let connection = cluster.pool()?.acquire().await?;
            Ok::<_, anyhow::Error>(
                connection
                    .client()
                    .query_opt(
                        "SELECT id FROM job_events WHERE id=$1 AND job_id=$2",
                        &[&after, &id],
                    )
                    .await?
                    .is_some(),
            )
        }
        .await;
        match check {
            Ok(true) => (),
            Ok(false) => {
                return failure(
                    StatusCode::BAD_REQUEST,
                    "Last-Event-ID does not belong to job",
                );
            }
            Err(err) => return error(err),
        }
    }
    let mut notifications = cluster.events_tx.subscribe();
    let stream = async_stream::stream! {
        let mut cursor=after;
        let mut terminal_observed=false;
        loop {
            let rows=match cluster.events(&id,cursor).await {Ok(rows)=>rows,Err(_)=>break};
            let empty=rows.is_empty();
            for row in rows {
                cursor=row["id"].as_i64().unwrap_or(cursor);
                yield Ok::<_,Infallible>(Event::default().id(cursor.to_string()).event(row["event_type"].as_str().unwrap_or("status")).data(row["payload_json"].to_string()));
            }
            if !empty {continue;}
            if terminal_observed {break;}
            let terminal=match cluster.job(&actor,&id).await {Ok(job)=>["SUCCEEDED","FAILED","CANCELLED"].contains(&job["status"].as_str().unwrap_or_default()),Err(_)=>break};
            if terminal {
                terminal_observed=true;
                continue;
            }
            tokio::select! {_ = notifications.recv()=>(),_ = tokio::time::sleep(Duration::from_millis(250))=>()}
        }
    };
    Sse::new(stream)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(10)))
        .into_response()
}
