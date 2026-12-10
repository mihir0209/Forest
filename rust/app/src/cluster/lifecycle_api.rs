use super::{
    Cluster,
    api::{admin, error, failure},
    deployments::{DeploymentRequest, LifecycleActor},
    signing::SignedManifest,
};
use crate::routes::AppState;
use axum::{
    Extension, Json, Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde_json::{Value, json};
use std::sync::Arc;

pub(super) fn router() -> Router<AppState> {
    Router::new()
        .route("/v1/admin/models", get(models).post(register))
        .route("/v1/admin/models/guided", post(guided_register))
        .route("/v1/admin/models/registration-config", get(registration_config))
        .route("/v1/admin/worker-release", get(worker_release))
        .route("/v1/admin/deployments", get(deployments).post(deploy))
        .route("/v1/admin/deployments/{id}", get(deployment))
        .route("/v1/admin/deployments/{id}/{action}", post(control))
        .route(
            "/v1/admin/deployments/{id}/{action}/confirm",
            post(confirm_control),
        )
        .route("/v1/admin/operations/confirm", post(confirm))
        .route("/v1/admin/workers/{id}/operations", post(single))
}

async fn registration_config(State(state): State<AppState>, Extension(cluster): Extension<Arc<Cluster>>, headers: HeaderMap) -> Response {
    if let Err(response) = lifecycle_actor(&state, &headers) { return response; }
    response(Ok(json!({"signing_ready":cluster.signing.as_ref().is_some_and(|signer| signer.can_sign()),"repository_bases":cluster.signing.as_ref().map(|signer| &signer.repository_bases)})))
}

async fn guided_register(State(state): State<AppState>, Extension(cluster): Extension<Arc<Cluster>>, headers: HeaderMap, Json(request): Json<super::model_registration::Registration>) -> Response {
    let actor = match lifecycle_actor(&state, &headers) { Ok(actor) => actor, Err(response) => return response };
    if actor.require_fresh_mfa().is_err() { return failure(StatusCode::FORBIDDEN, "Verify your authenticator in Security before registering a model; verification lasts until your session expires."); }
    let (manifest, profile) = match request.build() { Ok(value) => value, Err(error) => return failure(StatusCode::BAD_REQUEST, &error.to_string()) };
    match cluster.register_guided_manifest(&actor, manifest).await {
        Ok(mut value) => { value["worker_endpoint_profile"] = json!(profile); response(Ok(value)) },
        Err(error) => response(Err(error)),
    }
}

async fn worker_release(
    State(state): State<AppState>,
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = lifecycle_actor(&state, &headers) {
        return response;
    }
    let signer = cluster.signing.as_deref();
    let configured = signer.is_some_and(super::signing::SigningService::worker_release_ready);
    let base_url = signer.and_then(super::signing::SigningService::worker_release_base_display);
    response(Ok(
        json!({"configured":configured,"base_url":base_url}),
    ))
}

fn response(result: anyhow::Result<Value>) -> Response {
    match result {
        Ok(value) => ([(header::CACHE_CONTROL, "no-store")], Json(value)).into_response(),
        Err(err) => error(err),
    }
}

pub(super) fn lifecycle_actor(state: &AppState, headers: &HeaderMap) -> Result<LifecycleActor, Response> {
    if state.db.pg_backend().is_some() {
        return LifecycleActor::from_principal(&super::security::authenticate(state, headers)?)
            .map_err(|_| failure(StatusCode::FORBIDDEN, "admin required"));
    }
    LifecycleActor::authenticated_admin(&admin(state, headers)?)
        .map_err(|_| failure(StatusCode::FORBIDDEN, "authenticated admin required"))
}

async fn models(
    State(state): State<AppState>,
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = super::api::fleet_reader(&state, &headers) {
        return response;
    }
    response(
        cluster
            .manifests()
            .await
            .map(|models| json!({"models":models})),
    )
}

async fn register(
    State(state): State<AppState>,
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
    Json(manifest): Json<SignedManifest>,
) -> Response {
    let actor = match admin(&state, &headers) {
        Ok(actor) => actor,
        Err(response) => return response,
    };
    response(cluster.register_manifest(&actor, manifest).await)
}

async fn deployments(
    State(state): State<AppState>,
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = super::api::fleet_reader(&state, &headers) {
        return response;
    }
    response(
        cluster
            .deployments()
            .await
            .map(|deployments| json!({"deployments":deployments})),
    )
}

async fn deployment(
    State(state): State<AppState>,
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if let Err(response) = super::api::fleet_reader(&state, &headers) {
        return response;
    }
    response(cluster.deployment(&id).await)
}

async fn deploy(
    State(state): State<AppState>,
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
    Json(request): Json<DeploymentRequest>,
) -> Response {
    let actor = match lifecycle_actor(&state, &headers) {
        Ok(actor) => actor,
        Err(response) => return response,
    };
    if request.action.destructive() && actor.require_fresh_mfa().is_err() {
        return failure(
            StatusCode::FORBIDDEN,
            "fresh actor-bound admin MFA assurance required",
        );
    }
    response(cluster.create_deployment(&actor, request).await)
}

async fn confirm(
    State(state): State<AppState>,
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
    Json(request): Json<DeploymentRequest>,
) -> Response {
    let actor = match lifecycle_actor(&state, &headers) {
        Ok(actor) => actor,
        Err(response) => return response,
    };
    if actor.require_fresh_mfa().is_err() {
        return failure(
            StatusCode::FORBIDDEN,
            "fresh actor-bound admin MFA assurance required",
        );
    }
    response(
        cluster
            .confirm_deployment(&actor, &request)
            .await
            .map(|token| json!({"confirmation":token,"expires_in":120})),
    )
}

async fn single(
    State(state): State<AppState>,
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(mut request): Json<DeploymentRequest>,
) -> Response {
    let actor = match lifecycle_actor(&state, &headers) {
        Ok(actor) => actor,
        Err(response) => return response,
    };
    if request.all
        || request.lan_group.is_some()
        || (!request.workers.is_empty() && request.workers != vec![id.clone()])
    {
        return failure(StatusCode::BAD_REQUEST, "single worker target mismatch");
    }
    request.workers = vec![id];
    if request.action.destructive() && actor.require_fresh_mfa().is_err() {
        return failure(
            StatusCode::FORBIDDEN,
            "fresh actor-bound admin MFA assurance required",
        );
    }
    response(cluster.create_deployment(&actor, request).await)
}

async fn control(
    State(state): State<AppState>,
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
    Path((id, action)): Path<(String, String)>,
    Json(body): Json<Value>,
) -> Response {
    let actor = match lifecycle_actor(&state, &headers) {
        Ok(actor) => actor,
        Err(response) => return response,
    };
    if actor.require_fresh_mfa().is_err() {
        return failure(
            StatusCode::FORBIDDEN,
            "fresh actor-bound admin MFA assurance required",
        );
    }
    response(
        cluster
            .control_deployment(
                &actor,
                &id,
                &action,
                body["confirmation"].as_str().unwrap_or_default(),
            )
            .await,
    )
}

async fn confirm_control(
    State(state): State<AppState>,
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
    Path((id, action)): Path<(String, String)>,
) -> Response {
    let actor = match lifecycle_actor(&state, &headers) {
        Ok(actor) => actor,
        Err(response) => return response,
    };
    if actor.require_fresh_mfa().is_err() {
        return failure(
            StatusCode::FORBIDDEN,
            "fresh actor-bound admin MFA assurance required",
        );
    }
    response(
        cluster
            .confirm_deployment_control(&actor, &id, &action)
            .await
            .map(|token| json!({"confirmation":token,"expires_in":120})),
    )
}
