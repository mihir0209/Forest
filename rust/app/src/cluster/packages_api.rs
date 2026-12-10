use super::{api::{failure, fleet_reader}, deployments::DeploymentRequest, lifecycle_api::lifecycle_actor, packages::{Recipe, Transfer, LanPeer, file_source_id}, signing::{Action, SourceGrant}};
use crate::routes::AppState;
use axum::{Extension, Router, extract::State, http::{HeaderMap, StatusCode}, response::{Response, IntoResponse}, routing::{get, post}, Json};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;

pub(super) fn router() -> Router<AppState> { Router::new().route("/v1/admin/packages", get(list_packages)).route("/v1/admin/packages/validate", post(validate)).route("/v1/admin/packages/huggingface", post(huggingface)).route("/v1/admin/packages/download", post(download)).route("/v1/admin/packages/sync", post(sync)) }

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct DownloadRequest { pub recipe: Recipe, pub storage_root: String, pub path: String, #[serde(default)] pub workers: Vec<String>, #[serde(default)] pub confirmation: Option<String> }

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct HuggingFaceRequest { repo: String, #[serde(default)] revision: Option<String>, #[serde(default)] preview: bool, #[serde(default)] files: Vec<String> }

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SyncRequest { recipe: Recipe, storage_root: String, path: String, source_worker: String, destination_worker: String, source_storage_root: String, source_path: String, #[serde(default)] confirmation: Option<String> }

async fn list_packages(State(state): State<AppState>, Extension(cluster): Extension<Arc<super::Cluster>>, headers: HeaderMap) -> Response {
    if let Err(response) = fleet_reader(&state, &headers) { return response; }
    let Ok(pool) = cluster.pool() else { return failure(StatusCode::SERVICE_UNAVAILABLE, "cluster unavailable") };
    let result = async {
        let connection = pool.acquire().await?;
        let packages = connection.client().query("SELECT (to_jsonb(p)-'recipe_json'||jsonb_build_object('recipe',p.recipe_json,'sha256',p.recipe_sha256))::text FROM model_packages p ORDER BY created_at DESC LIMIT 500", &[]).await?.iter().map(super::store::row_json).collect::<anyhow::Result<Vec<_>>>()?;
        let locations = connection.client().query("SELECT receipt_json::text FROM model_locations ORDER BY verified_at DESC LIMIT 1000", &[]).await?.iter().map(super::store::row_json).collect::<anyhow::Result<Vec<_>>>()?;
        Ok::<_,anyhow::Error>(json!({"packages":packages,"locations":locations}))
    }.await;
    match result { Ok(value) => (StatusCode::OK,Json(value)).into_response(), Err(error) => failure(StatusCode::SERVICE_UNAVAILABLE, &error.to_string()) }
}

async fn validate(State(state): State<AppState>, Extension(cluster): Extension<Arc<super::Cluster>>, headers: HeaderMap, Json(recipe): Json<Recipe>) -> Response {
    if let Err(response) = fleet_reader(&state, &headers) { return response; }
    match recipe.validate().and_then(|_| { let signer = cluster.signing.as_ref().ok_or_else(|| anyhow::anyhow!("Package signing is not configured"))?; for file in &recipe.files { super::packages::source_allowed(&file.url, &signer.repository_bases)?; } Ok(()) }) {
        Ok(()) => (StatusCode::OK, Json(json!({"valid":true,"sha256":recipe.digest().unwrap_or_default(),"bytes":recipe.bytes()}))).into_response(),
        Err(error) => failure(StatusCode::BAD_REQUEST, &error.to_string()),
    }
}

async fn download(State(state): State<AppState>, Extension(cluster): Extension<Arc<super::Cluster>>, headers: HeaderMap, Json(input): Json<DownloadRequest>) -> Response {
    let actor = match lifecycle_actor(&state, &headers) { Ok(actor) => actor, Err(response) => return response };
    let expires = chrono::Utc::now().timestamp() + 3600;
    let mut sources = std::collections::BTreeMap::new();
    for file in &input.recipe.files {
        sources.insert(file_source_id(&file.path), SourceGrant { url: file.url.clone(), expires_at: expires });
    }
    let request = DeploymentRequest { action: Action::FetchPackage, command: None, workers: input.workers.clone(), lan_group: None, all: input.workers.is_empty(), model_id: None, version: None, canary_worker_id: None, batch_size: 1, failure_threshold: 1, expires_in: 3600, sources, pre_signed: vec![], confirmation: input.confirmation, transfer: Some(super::packages::Transfer { recipe: input.recipe, storage_root: input.storage_root, path: input.path, source: None, destination_ip: None, source_storage_root:None, source_path:None }) };
    if let Err(error) = request.validate_for_api() { return failure(StatusCode::BAD_REQUEST, &error.to_string()); }
    let mut request = request;
    if request.confirmation.is_none() { request.confirmation = match cluster.confirm_deployment(&actor, &request).await { Ok(value) => Some(value), Err(error) => return failure(StatusCode::FORBIDDEN, &error.to_string()) }; }
    match cluster.create_deployment(&actor, request).await { Ok(value) => (StatusCode::ACCEPTED, Json(value)).into_response(), Err(error) => failure(StatusCode::BAD_REQUEST, &error.to_string()) }
}

async fn huggingface(State(state): State<AppState>, Extension(_cluster): Extension<Arc<super::Cluster>>, headers: HeaderMap, Json(input): Json<HuggingFaceRequest>) -> Response {
    let actor = match lifecycle_actor(&state, &headers) { Ok(actor) => actor, Err(response) => return response };
    if actor.require_fresh_mfa().is_err() { return failure(StatusCode::FORBIDDEN, "Verify your authenticator in Security before importing a package"); }
    if input.preview {
        return match super::package_import::huggingface_preview(&input.repo, input.revision.as_deref()).await {
            Ok(value) => (StatusCode::OK, Json(value)).into_response(),
            Err(error) => failure(StatusCode::BAD_REQUEST, &error.to_string()),
        };
    }
    match super::package_import::huggingface(&input.repo, input.revision.as_deref(), &input.files).await {
        Ok(recipe) => (StatusCode::OK, Json(json!({"sha256":recipe.digest().unwrap_or_default(),"bytes":recipe.bytes(),"recipe":recipe}))).into_response(),
        Err(error) => failure(StatusCode::BAD_REQUEST, &error.to_string()),
    }
}

async fn sync(State(state): State<AppState>, Extension(cluster): Extension<Arc<super::Cluster>>, headers: HeaderMap, Json(input): Json<SyncRequest>) -> Response {
    let actor = match lifecycle_actor(&state, &headers) { Ok(actor) => actor, Err(response) => return response };
    if actor.require_fresh_mfa().is_err() { return failure(StatusCode::FORBIDDEN, "Verify your authenticator in Security before syncing a package"); }
    if input.source_worker == input.destination_worker { return failure(StatusCode::BAD_REQUEST, "Source and destination workers must differ"); }
    if let Err(error) = input.recipe.validate() { return failure(StatusCode::BAD_REQUEST, &error.to_string()); }
    let pool = match cluster.pool() { Ok(pool) => pool, Err(error) => return failure(StatusCode::SERVICE_UNAVAILABLE, &error.to_string()) };
    let connection = match pool.acquire().await { Ok(connection) => connection, Err(error) => return failure(StatusCode::SERVICE_UNAVAILABLE, &error.to_string()) };
    let source_row = match connection.client().query_opt("SELECT capabilities_json::text FROM workers WHERE id=$1 AND status='online'", &[&input.source_worker]).await { Ok(row) => row, Err(error) => return failure(StatusCode::SERVICE_UNAVAILABLE, &error.to_string()) };
    let destination_row = match connection.client().query_opt("SELECT capabilities_json::text FROM workers WHERE id=$1 AND status='online'", &[&input.destination_worker]).await { Ok(row) => row, Err(error) => return failure(StatusCode::SERVICE_UNAVAILABLE, &error.to_string()) };
    let Some(source_row) = source_row else { return failure(StatusCode::BAD_REQUEST, "Source worker is not online"); };
    let Some(destination_row) = destination_row else { return failure(StatusCode::BAD_REQUEST, "Destination worker is not online"); };
    let source_caps: serde_json::Value = serde_json::from_str(source_row.get(0)).unwrap_or_default();
    let destination_caps: serde_json::Value = serde_json::from_str(destination_row.get(0)).unwrap_or_default();
    let Some(source_lan) = source_caps.get("lan_sync") else { return failure(StatusCode::BAD_REQUEST, "Source worker has not enabled LAN sync"); };
    let Some(destination_lan) = destination_caps.get("lan_sync") else { return failure(StatusCode::BAD_REQUEST, "Destination worker has not enabled LAN sync"); };
    let address: std::net::SocketAddr = match serde_json::from_value(source_lan["address"].clone()) { Ok(address) => address, Err(_) => return failure(StatusCode::BAD_REQUEST, "Source LAN address is invalid") };
    let destination: std::net::SocketAddr = match serde_json::from_value(destination_lan["address"].clone()) { Ok(address) => address, Err(_) => return failure(StatusCode::BAD_REQUEST, "Destination LAN address is invalid") };
    let source = LanPeer { worker_id: input.source_worker.clone(), address, certificate_b64: source_lan["certificate_b64"].as_str().unwrap_or_default().into() };
    let recorded = match connection.client().query_opt("SELECT id FROM model_locations WHERE worker_id=$1 AND package_sha256=$2 AND storage_root=$3 AND relative_path=$4", &[&input.source_worker, &input.recipe.digest().unwrap_or_default(), &input.source_storage_root, &input.source_path]).await {
        Ok(value) => value, Err(error) => return failure(StatusCode::SERVICE_UNAVAILABLE, &error.to_string()),
    };
    if recorded.is_none() { return failure(StatusCode::BAD_REQUEST, "Source has no verified receipt at this location"); }
    let transfer = Transfer { recipe: input.recipe, storage_root: input.storage_root, path: input.path, source: Some(source), destination_ip: Some(destination.ip()), source_storage_root:Some(input.source_storage_root), source_path:Some(input.source_path) };
    let request = DeploymentRequest { action: Action::SyncPackage, command: None, workers: vec![input.destination_worker], lan_group: None, all: false, model_id: None, version: None, canary_worker_id: None, batch_size: 1, failure_threshold: 1, expires_in: 900, sources: std::collections::BTreeMap::new(), pre_signed: vec![], confirmation: input.confirmation, transfer: Some(transfer) };
    if let Err(error) = request.validate_for_api() { return failure(StatusCode::BAD_REQUEST, &error.to_string()); }
    let mut request = request;
    if request.confirmation.is_none() { request.confirmation = match cluster.confirm_deployment(&actor, &request).await { Ok(value) => Some(value), Err(error) => return failure(StatusCode::FORBIDDEN, &error.to_string()) }; }
    match cluster.create_deployment(&actor, request).await { Ok(value) => (StatusCode::ACCEPTED, Json(value)).into_response(), Err(error) => failure(StatusCode::BAD_REQUEST, &error.to_string()) }
}
