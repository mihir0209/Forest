//! Master-only Telegram provisioning. Private transport configuration never
//! crosses the dashboard boundary; upstream responses are explicitly projected.
use super::{alerts, protocol, security, security_api, store, telegram};
use crate::routes::AppState;
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::Response,
    routing::{delete, get, post},
};
use serde_json::{Value, json};

pub(super) fn router() -> Router<AppState> {
    Router::new()
        .route("/api/cluster/admin/telegram", get(status))
        .route("/api/cluster/admin/telegram/probe", post(probe))
        .route("/api/cluster/admin/telegram/bindings", post(link))
        .route("/api/cluster/admin/telegram/bindings/{id}", delete(revoke))
        .route(
            "/api/cluster/admin/telegram/webhook",
            post(register_webhook),
        )
        .route("/api/cluster/admin/telegram/test", post(test_message))
}

fn admin(state: &AppState, headers: &HeaderMap) -> Result<security::Principal, Response> {
    let actor = security::authenticate(state, headers)?;
    if !actor.is_admin() || actor.session_hash.is_none() {
        return Err(super::api::failure(
            StatusCode::FORBIDDEN,
            "persisted admin session required",
        ));
    }
    Ok(actor)
}

fn response(result: Result<Value>) -> Response {
    match result {
        Err(error) if error.to_string() == "fresh MFA required" => {
            super::api::failure(StatusCode::FORBIDDEN, "fresh session MFA required")
        }
        other => security_api::response(other),
    }
}

fn webhook_secret() -> Result<String> {
    let secret = std::env::var("TELEGRAM_WEBHOOK_SECRET").unwrap_or_default();
    ensure!(
        (1..=256).contains(&secret.len())
            && secret
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')),
        "invalid webhook secret"
    );
    Ok(secret)
}

fn webhook_url() -> Result<url::Url> {
    let value = std::env::var("TELEGRAM_WEBHOOK_URL").unwrap_or_default();
    validate_webhook_url(&value)
}

fn validate_webhook_url(value: &str) -> Result<url::Url> {
    ensure!(value.len() <= 2048, "invalid webhook URL");
    let url = url::Url::parse(value).context("invalid webhook URL")?;
    let host = url
        .host_str()
        .unwrap_or_default()
        .trim_end_matches('.')
        .to_ascii_lowercase();
    // Telegram's callback must be public. IP literals and local-only hostnames
    // are intentionally excluded; there is no reason to provision them here.
    ensure!(
        url.scheme() == "https"
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && url.path() == "/telegram/webhook"
            && url.port_or_known_default() == Some(443)
            && matches!(url.host(), Some(url::Host::Domain(_)))
            && host.contains('.')
            && host != "localhost"
            && !host.ends_with(".localhost")
            && !host.ends_with(".local")
            && !host.ends_with(".internal"),
        "invalid public webhook URL"
    );
    Ok(url)
}

async fn status(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let actor = match admin(&state, &headers) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    response(async {
        let pool = security::pool(&state.db)?;
        let mut connection = pool.acquire().await?;
        let tx = connection.client_mut().transaction().await?;
        security::require_admin(&tx, &actor.id).await?;
        let mode = security::auth_mode()?;
        security::current_session_expiry(&tx, &actor.id, actor.session_hash.as_deref().unwrap()).await?;
        let rows = tx.query("SELECT a.telegram_user_id,a.user_id,u.email,u.display_name,a.active,a.session_hash,EXISTS(SELECT 1 FROM user_roles ur JOIN roles r ON r.id=ur.role_id WHERE ur.user_id=u.id AND r.name='admin') FROM telegram_admins a JOIN users u ON u.id=a.user_id ORDER BY a.active DESC,a.telegram_user_id LIMIT 1000", &[]).await?;
        let mfa_expiry = security::mfa_assurance_expiry(&tx, &actor.id, actor.session_hash.as_deref().unwrap()).await.ok();
        let sensitive_expiry = security::sensitive_action_expiry(&tx, &actor.id, actor.session_hash.as_deref().unwrap()).await.ok();
        let mut bindings = Vec::new();
        for row in rows {
            let id: i64 = row.get(0);
            let user: String = row.get(1);
            let session: Option<String> = row.get(5);
            let active: bool = row.get(4);
            let mut expiry = None;
            if active && telegram::env_allows(id) && row.get::<_,bool>(6) {
                if let Some(session) = session.as_deref() {
                    expiry = security::sensitive_action_expiry(&tx, &user, session).await.ok();
                }
            }
            bindings.push(json!({"telegram_user_id":id,"user_id":user,"email":row.get::<_,Option<String>>(2),
                "display_name":row.get::<_,Option<String>>(3),"active":active,"own":user==actor.id,
                "allowed":telegram::env_allows(id),"authorized_until_epoch":expiry.map(|end| end.timestamp()),
                "sensitive_actions_allowed":expiry.is_some(),"sensitive_actions_expires_at":expiry}));
        }
        let accounts = tx.query("SELECT u.id,u.email,u.display_name FROM users u WHERE u.status='active' AND EXISTS(SELECT 1 FROM user_roles ur JOIN roles r ON r.id=ur.role_id WHERE ur.user_id=u.id AND r.name IN ('admin','operator')) ORDER BY u.created_at,u.id LIMIT 1000", &[]).await?.iter().map(|row| json!({"id":row.get::<_,String>(0),"email":row.get::<_,Option<String>>(1),"display_name":row.get::<_,Option<String>>(2)})).collect::<Vec<_>>();
        tx.commit().await?;
        let url = webhook_url().ok();
        Ok(json!({"configured":{
            "bot_token":std::env::var("TELEGRAM_BOT_TOKEN").is_ok_and(|token| !token.is_empty()),
            "transport":alerts::transport().is_ok_and(|transport| transport.is_some()),
            "webhook_secret":webhook_secret().is_ok(),"webhook_url":url.is_some(),
            "test_transport":std::env::var_os("FOREST_TELEGRAM_TEST_URL").is_some()
        },"webhook_url":url.map(|url| url.to_string()),"bindings":bindings,"accounts":accounts,"mfa_fresh":mfa_expiry.is_some(),"mfa_expires_at":mfa_expiry,
            "security_mode":mode.as_str(),"mfa_required":mode==security::AuthMode::Mfa,
            "sensitive_actions_allowed":sensitive_expiry.is_some(),"sensitive_actions_expires_at":sensitive_expiry}))
    }.await)
}

// Both the dashboard route and the historical link route use this admission path.
pub(super) async fn link(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let actor = match admin(&state, &headers) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    response(async {
        let user = body["user_id"].as_str().filter(|v| !v.is_empty() && v.len() <= 256).context("account required")?;
        let id = body["telegram_user_id"].as_i64().filter(|id| *id > 0 && *id <= 9_007_199_254_740_991).context("numeric Telegram ID required")?;
        let pool = security::pool(&state.db)?; let mut connection = pool.acquire().await?; let tx = connection.client_mut().transaction().await?;
        security::require_admin(&tx, &actor.id).await?;
        security_api::require_assurance(&tx, &actor.id, actor.session_hash.as_deref().unwrap()).await?;
        ensure!(tx.query_opt("SELECT id FROM users u WHERE id=$1 AND status='active' AND EXISTS(SELECT 1 FROM user_roles ur JOIN roles r ON r.id=ur.role_id WHERE ur.user_id=u.id AND r.name IN ('admin','operator')) FOR SHARE", &[&user]).await?.is_some(), "active admin or operator required");
        // Unique-key conflict handling also fences concurrent attempts at ownership takeover.
        let changed = tx.execute("INSERT INTO telegram_admins(telegram_user_id,user_id) VALUES($1,$2) ON CONFLICT(telegram_user_id) DO UPDATE SET active=true,session_hash=CASE WHEN telegram_admins.active THEN telegram_admins.session_hash ELSE NULL END WHERE telegram_admins.user_id=excluded.user_id", &[&id,&user]).await?;
        ensure!(changed == 1, "Telegram ID already belongs to another account");
        store::audit(&tx, &actor.id, &format!("telegram:{id}"), "telegram.link").await?;
        tx.commit().await?; Ok(json!({"linked":true}))
    }.await)
}

async fn revoke(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<i64>,
) -> Response {
    let actor = match admin(&state, &headers) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    response(async {
        ensure!(id > 0, "numeric Telegram ID required");
        let pool = security::pool(&state.db)?; let mut connection = pool.acquire().await?; let tx = connection.client_mut().transaction().await?;
        security::require_admin(&tx, &actor.id).await?;
        security_api::require_assurance(&tx, &actor.id, actor.session_hash.as_deref().unwrap()).await?;
        ensure!(tx.execute("UPDATE telegram_admins SET active=false,session_hash=NULL WHERE telegram_user_id=$1", &[&id]).await? == 1, "Telegram binding unavailable");
        tx.execute("UPDATE telegram_nonces SET consumed_at=now() WHERE telegram_user_id=$1 AND consumed_at IS NULL", &[&id]).await?;
        store::audit(&tx, &actor.id, &format!("telegram:{id}"), "telegram.revoke").await?;
        tx.commit().await?; Ok(json!({"revoked":true}))
    }.await)
}

async fn probe(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if let Err(error) = admin(&state, &headers) {
        return error;
    }
    response(
        async {
            let bot = alerts::bot_request("getMe", &json!({})).await?;
            let id = bot["id"]
                .as_i64()
                .filter(|id| *id > 0)
                .context("invalid bot identity")?;
            let username = bot["username"]
                .as_str()
                .filter(|name| {
                    (5..=64).contains(&name.len())
                        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                })
                .context("invalid bot identity")?;
            ensure!(bot["is_bot"] == true, "invalid bot identity");
            let info = alerts::bot_request("getWebhookInfo", &json!({})).await?;
            let actual = info["url"].as_str().context("invalid webhook status")?;
            let pending = info["pending_update_count"]
                .as_u64()
                .context("invalid webhook status")?;
            Ok(json!({"bot":{"id":id,"username":username},"webhook":{
            "registered":!actual.is_empty(),
            "matches_configured":webhook_url().is_ok_and(|url| url.as_str() == actual),
            "pending_update_count":pending,"has_error":info.get("last_error_date").is_some(),
            "last_error_date":info["last_error_date"].as_i64()
        },"fixture":std::env::var_os("FOREST_TELEGRAM_TEST_URL").is_some()}))
        }
        .await,
    )
}

async fn register_webhook(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let actor = match admin(&state, &headers) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    response(
        async {
            let pool = security::pool(&state.db)?;
            let mut connection = pool.acquire().await?;
            let tx = connection.client_mut().transaction().await?;
            security::require_admin(&tx, &actor.id).await?;
            security_api::require_assurance(&tx, &actor.id, actor.session_hash.as_deref().unwrap())
                .await?;
            let url = webhook_url()?;
            let secret = webhook_secret()?;
            // Audit admission commits before the external side effect. The existing
            // HTTP boundary records a failure too if the upstream call is rejected.
            store::audit(
                &tx,
                &actor.id,
                "telegram:webhook",
                "telegram.webhook.request",
            )
            .await?;
            tx.commit().await?;
            drop(connection);
            ensure!(
                alerts::bot_request(
                    "setWebhook",
                    &json!({"url":url.as_str(),"secret_token":secret,
            "allowed_updates":["message","callback_query"],"drop_pending_updates":false})
                )
                .await?
                    == true,
                "Telegram webhook registration rejected"
            );
            ensure!(
                alerts::bot_request("setMyCommands", &json!({"commands":telegram::slash_commands(),"scope":{"type":"all_private_chats"}})).await? == true,
                "Telegram slash-command menu registration rejected; retry registration"
            );
            let mut connection = pool.acquire().await?;
            let tx = connection.client_mut().transaction().await?;
            store::audit(
                &tx,
                &actor.id,
                "telegram:webhook",
                "telegram.webhook.register",
            )
            .await?;
            tx.commit().await?;
            Ok(json!({"registered":true,"commands_registered":true}))
        }
        .await,
    )
}

async fn test_message(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let actor = match admin(&state, &headers) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    response(async {
        let id = body["telegram_user_id"].as_i64().filter(|id| *id > 0).context("numeric Telegram ID required")?;
        ensure!(telegram::env_allows(id), "Telegram ID not allowed");
        ensure!(alerts::transport()?.is_some(), "Telegram is not configured");
        let pool = security::pool(&state.db)?;
        let mut connection = pool.acquire().await?;
        let tx = connection.client_mut().transaction().await?;
        security::require_admin(&tx, &actor.id).await?;
        security_api::require_assurance(&tx, &actor.id, actor.session_hash.as_deref().unwrap()).await?;
        ensure!(tx.query_opt("SELECT telegram_user_id FROM telegram_admins WHERE telegram_user_id=$1 AND user_id=$2 AND active FOR UPDATE", &[&id,&actor.id]).await?.is_some(), "linked Telegram ID required");
        let key = format!("telegram-test:{}", protocol::identifier());
        alerts::enqueue(&tx, "telegram.message", &key, json!({"chat_id":id,"text":"Forest test message: your master can deliver Telegram notifications. Send /status to check the cluster."})).await?;
        let outbox: i64 = tx.query_one("SELECT id FROM outbox WHERE dedup_key=$1", &[&key]).await?.get(0);
        store::audit(&tx, &actor.id, &format!("telegram:{id}"), "telegram.test.enqueue").await?;
        tx.commit().await?;
        Ok(json!({"queued":true,"outbox_id":outbox}))
    }.await)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn webhook_configuration_excludes_local_and_injected_destinations() {
        assert!(validate_webhook_url("https://master.example.com/telegram/webhook").is_ok());
        for value in [
            "http://master.example.com/telegram/webhook",
            "https://localhost/telegram/webhook",
            "https://127.0.0.1/telegram/webhook",
            "https://[::1]/telegram/webhook",
            "https://private.local/telegram/webhook",
            "https://user:secret@master.example.com/telegram/webhook",
            "https://master.example.com/telegram/webhook?token=secret",
            "https://master.example.com/other",
            "https://master.example.com/telegram/webhook#secret",
            "https://master.example.com:8443/telegram/webhook",
        ] {
            assert!(validate_webhook_url(value).is_err(), "{value}");
        }
    }
}
