use super::{
    protocol, quotas,
    security::{self, Principal},
    store,
};
use crate::routes::AppState;
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    body::Body,
    extract::{Path, State},
    http::{HeaderMap, Method, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use serde_json::{Value, json};

pub(super) fn router() -> Router<AppState> {
    Router::new()
        .route("/api/admin/users", get(users).post(create_user))
        .route(
            "/api/admin/users/{id}",
            get(user).patch(update_user).delete(delete_user),
        )
        .route("/api/cluster/auth/login", post(login))
        .route("/api/cluster/auth/session", get(session).delete(logout))
        .route("/api/cluster/auth/mfa/enroll", post(super::mfa::enroll))
        .route("/api/cluster/auth/mfa/confirm", post(super::mfa::confirm))
        .route("/api/cluster/auth/mfa/verify", post(super::mfa::verify))
        .route(
            "/api/cluster/auth/mfa/authenticators",
            get(super::mfa::list),
        )
        .route(
            "/api/cluster/auth/mfa/authenticators/{id}",
            delete(super::mfa::remove),
        )
        .route("/api/cluster/auth/mfa/disable", post(super::mfa::disable))
        .route("/api/cluster/auth/telegram/link", post(link_telegram))
        .route(
            "/api/cluster/auth/telegram/authorize",
            post(authorize_telegram),
        )
        .route("/api/cluster/admin/audit", get(audit_log))
}

pub(super) fn response(result: Result<Value>) -> Response {
    match result {
        Ok(value) => ([(header::CACHE_CONTROL, "no-store")], Json(value)).into_response(),
        Err(error) => super::api::failure(StatusCode::BAD_REQUEST, security_message(&error)),
    }
}

fn security_message(error: &anyhow::Error) -> &'static str {
    match error.to_string().as_str() {
        "fresh MFA required" => {
            "Verify your current authenticator code first. Verification lasts until this session expires. Adding an authenticator keeps your existing authenticators active."
        }
        "invalid MFA code" => {
            "The six-digit code does not match the selected authenticator. Enable automatic date, time and time zone on your phone, then try a current code."
        }
        "authenticator unavailable" => {
            "This authenticator is unavailable for this account and operation. Refresh the authenticator list."
        }
        "pending authenticator ID required" => {
            "Select the pending authenticator to confirm, then enter a code from that authenticator."
        }
        "authenticator limit reached" => {
            "This account already has 10 authenticators. Remove an unused or pending authenticator first."
        }
        "invalid authenticator name" => {
            "Enter an authenticator name containing 1 to 64 characters."
        }
        "invalid FOREST_AUTH_MODE: expected mfa or password" => {
            "Forest authentication configuration is invalid. Set FOREST_AUTH_MODE to mfa or password."
        }
        "replayed MFA code" => {
            "This authenticator code was already used. Wait for the next code in that authenticator and try again."
        }
        "superseded MFA code" => {
            "This code is older than the latest accepted code. Wait for a new code, and check automatic date, time and time zone on your phone."
        }
        "MFA attempts exceeded" => {
            "Too many MFA attempts. Wait for the next 30-second authenticator window before retrying."
        }
        "enroll MFA first" => {
            "Create an authenticator enrollment first, add its secret to your authenticator, then enter its six-digit code."
        }
        "user session required" | "session required" | "invalid session" => {
            "Sign in again with your dashboard account to manage its authenticator."
        }
        _ => "invalid or unauthorized security request",
    }
}

fn admin(state: &AppState, headers: &HeaderMap) -> Result<Principal, Response> {
    let actor = security::authenticate(state, headers)?;
    if !actor.is_admin() {
        return Err(super::api::failure(StatusCode::FORBIDDEN, "admin required"));
    }
    Ok(actor)
}

async fn users(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if let Err(error) = admin(&state, &headers) {
        return error;
    }
    response(async {
        let pool = security::pool(&state.db)?; let connection = pool.acquire().await?;
        let rows = connection.client().query("SELECT jsonb_build_object('id',u.id,'email',u.email,'display_name',u.display_name,'status',u.status,'mfa_enabled',EXISTS(SELECT 1 FROM user_authenticators a WHERE a.user_id=u.id AND a.state='active'),'quotas',u.quota_policy_json,'roles',(SELECT coalesce(jsonb_agg(r.name),'[]'::jsonb) FROM user_roles ur JOIN roles r ON r.id=ur.role_id WHERE ur.user_id=u.id))::text FROM users u ORDER BY u.created_at,u.id LIMIT 1000", &[]).await?;
        Ok(json!({"users":rows.iter().map(store::row_json).collect::<Result<Vec<_>>>()?}))
    }.await)
}

async fn user(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if let Err(error) = admin(&state, &headers) {
        return error;
    }
    response(read_user(&state, &id).await)
}

async fn read_user(state: &AppState, id: &str) -> Result<Value> {
    let pool = security::pool(&state.db)?;
    let connection = pool.acquire().await?;
    let row = connection.client().query_opt("SELECT jsonb_build_object('id',u.id,'email',u.email,'display_name',u.display_name,'status',u.status,'mfa_enabled',EXISTS(SELECT 1 FROM user_authenticators a WHERE a.user_id=u.id AND a.state='active'),'quotas',u.quota_policy_json,'roles',(SELECT coalesce(jsonb_agg(r.name),'[]'::jsonb) FROM user_roles ur JOIN roles r ON r.id=ur.role_id WHERE ur.user_id=u.id))::text FROM users u WHERE u.id=$1", &[&id]).await?.context("user not found")?;
    store::row_json(&row)
}

fn text<'a>(body: &'a Value, key: &str, max: usize) -> Result<&'a str> {
    body[key]
        .as_str()
        .filter(|value| !value.trim().is_empty() && value.len() <= max)
        .context("invalid field")
}

async fn create_user(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let actor = match admin(&state, &headers) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    let result = async {
        let email = text(&body, "email", 254)?.to_ascii_lowercase();
        ensure!(email.contains('@'), "invalid email");
        let credential = text(&body, "password", 72)?;
        ensure!(credential.len() >= 12, "credential too short");
        let role = body["role"].as_str().unwrap_or("user");
        ensure!(matches!(role, "admin"|"operator"|"user"), "invalid role");
        let policy = body.get("quotas").cloned().unwrap_or(json!({})); quotas::validate(&policy)?;
        let hash = bcrypt::hash(credential, bcrypt::DEFAULT_COST)?;
        let id = format!("user:{}", protocol::identifier());
        let pool = security::pool(&state.db)?; let mut connection = pool.acquire().await?;
        let tx = connection.client_mut().transaction().await?;
        security::require_admin(&tx, &actor.id).await?;
        if role != "user" || body.get("oidc_identity").is_some() {
            require_sensitive_assurance(&tx, &actor).await?;
        }
        tx.execute("INSERT INTO users(id,email,password_hash,display_name,quota_policy_json) VALUES($1,$2,$3,$4,$5::text::jsonb)", &[&id,&email,&hash,&body["display_name"].as_str().filter(|name| name.len()<=256),&policy.to_string()]).await?;
        tx.execute("INSERT INTO user_roles(user_id,role_id) VALUES($1,$2)", &[&id,&role]).await?;
        bind_identity(&tx, &id, &body).await?;
        store::audit(&tx, &actor.id, &id, "user.create").await?; tx.commit().await?;
        read_user(&state, &id).await
    }.await;
    match result {
        Ok(value) => (
            StatusCode::CREATED,
            [(header::CACHE_CONTROL, "no-store")],
            Json(value),
        )
            .into_response(),
        Err(error) if is_assurance_failure(&error) => {
            super::api::failure(StatusCode::FORBIDDEN, "fresh session MFA required")
        }
        Err(error) => response(Err(error)),
    }
}

async fn require_sensitive_assurance(
    tx: &tokio_postgres::Transaction<'_>,
    actor: &Principal,
) -> Result<()> {
    let session = actor
        .session_hash
        .as_deref()
        .context("persisted user session required")?;
    require_assurance(tx, &actor.id, session).await
}

fn is_assurance_failure(error: &anyhow::Error) -> bool {
    error.to_string().contains("fresh MFA required")
        || error
            .to_string()
            .contains("persisted user session required")
}

async fn bind_identity(tx: &tokio_postgres::Transaction<'_>, id: &str, body: &Value) -> Result<()> {
    if let Some(identity) = body.get("oidc_identity") {
        tx.execute("DELETE FROM cluster_identities WHERE user_id=$1", &[&id])
            .await?;
        if !identity.is_null() {
            let issuer = text(identity, "issuer", 2048)?;
            let subject = text(identity, "subject", 256)?;
            let parsed = url::Url::parse(issuer)?;
            ensure!(
                parsed.scheme() == "https"
                    && parsed.password().is_none()
                    && parsed.username().is_empty()
                    && parsed.query().is_none()
                    && parsed.fragment().is_none(),
                "invalid issuer"
            );
            tx.execute(
                "INSERT INTO cluster_identities(issuer,subject,user_id) VALUES($1,$2,$3)",
                &[&issuer, &subject, &id],
            )
            .await?;
        }
    }
    Ok(())
}

async fn update_user(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    let actor = match admin(&state, &headers) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    match update(&state, &actor, &id, &body).await {
        Err(error) if is_assurance_failure(&error) => {
            super::api::failure(StatusCode::FORBIDDEN, "fresh session MFA required")
        }
        result => response(result),
    }
}

async fn update(state: &AppState, actor: &Principal, id: &str, body: &Value) -> Result<Value> {
    ensure!(
        body.as_object().is_some_and(|object| !object.is_empty()
            && object.keys().all(|key| [
                "role",
                "status",
                "quotas",
                "password",
                "display_name",
                "oidc_identity"
            ]
            .contains(&key.as_str()))),
        "invalid update"
    );
    let role = body
        .get("role")
        .map(|_| text(body, "role", 16))
        .transpose()?;
    ensure!(
        role.is_none_or(|role| matches!(role, "admin" | "operator" | "user")),
        "invalid role"
    );
    let status = body
        .get("status")
        .map(|_| text(body, "status", 16))
        .transpose()?;
    ensure!(
        status.is_none_or(|status| matches!(status, "active" | "disabled" | "pending")),
        "invalid status"
    );
    if let Some(policy) = body.get("quotas") {
        quotas::validate(policy)?;
    }
    let sensitive = body.get("role").is_some()
        || body.get("status").and_then(Value::as_str) == Some("disabled")
        || body.get("password").is_some()
        || body.get("oidc_identity").is_some();
    let hash = if body.get("password").is_some() {
        let credential = text(body, "password", 72)?;
        ensure!(credential.len() >= 12, "credential too short");
        Some(bcrypt::hash(credential, bcrypt::DEFAULT_COST)?)
    } else {
        None
    };
    let pool = security::pool(&state.db)?;
    let mut connection = pool.acquire().await?;
    let tx = connection.client_mut().transaction().await?;
    security::require_admin(&tx, &actor.id).await?;
    if sensitive {
        require_sensitive_assurance(&tx, actor).await?;
    }
    ensure!(
        tx.query_opt("SELECT id FROM users WHERE id=$1 FOR UPDATE", &[&id])
            .await?
            .is_some(),
        "unknown user"
    );
    tx.execute("UPDATE users SET status=coalesce($2,status),password_hash=coalesce($3,password_hash),quota_policy_json=coalesce($4::text::jsonb,quota_policy_json),display_name=coalesce($5,display_name) WHERE id=$1", &[&id,&status,&hash,&body.get("quotas").map(Value::to_string),&body["display_name"].as_str().filter(|name|name.len()<=256)]).await?;
    if let Some(role) = role {
        tx.execute("DELETE FROM user_roles WHERE user_id=$1", &[&id])
            .await?;
        tx.execute(
            "INSERT INTO user_roles(user_id,role_id) VALUES($1,$2)",
            &[&id, &role],
        )
        .await?;
    }
    bind_identity(&tx, id, body).await?;
    tx.execute(
        "UPDATE cluster_sessions SET revoked_at=now() WHERE user_id=$1 AND revoked_at IS NULL",
        &[&id],
    )
    .await?;
    store::audit(&tx, &actor.id, id, "user.update").await?;
    tx.commit().await?;
    read_user(state, id).await
}

async fn delete_user(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let actor = match admin(&state, &headers) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    match update(&state, &actor, &id, &json!({"status":"disabled"})).await {
        Err(error) if is_assurance_failure(&error) => {
            super::api::failure(StatusCode::FORBIDDEN, "fresh session MFA required")
        }
        result => response(result),
    }
}

async fn login(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if state.rate_limiter.check_ip_headers(&headers).is_err() {
        return super::api::failure(StatusCode::TOO_MANY_REQUESTS, "login rate exceeded");
    }
    let result = async {
        let email = text(&body, "email", 254)?.to_ascii_lowercase();
        let credential = text(&body, "password", 72)?;
        let pool = security::pool(&state.db)?;
        let connection = pool.acquire().await?;
        let row = connection
            .client()
            .query_opt(
                "SELECT id,password_hash FROM users WHERE email=$1 AND status='active'",
                &[&email],
            )
            .await?;
        let hash = row
            .as_ref()
            .and_then(|row| row.get::<_, Option<String>>(1))
            .unwrap_or_else(|| {
                "$2b$12$LQv3c1yqBWVHxkd0LHAkCOYz6TtxV3rGJZ9SVhHGZKM56.IqcwW6y".into()
            });
        let valid = bcrypt::verify(credential, &hash).unwrap_or(false);
        ensure!(valid && row.is_some(), "invalid credentials");
        let id: String = row.unwrap().get(0);
        drop(connection);
        security::issue_session(&pool, &id, &state.config.jwt_secret).await
    }
    .await;
    match result {
        Ok(value) => session_response(value),
        Err(_) => super::api::failure(StatusCode::UNAUTHORIZED, "invalid credentials"),
    }
}

pub(crate) fn session_response(value: Value) -> Response {
    let cookie = session_cookie(&value);
    (
        [
            (header::CACHE_CONTROL, "no-store".to_string()),
            (header::SET_COOKIE, cookie),
        ],
        Json(value),
    )
        .into_response()
}

pub(crate) fn session_cookie(value: &Value) -> String {
    let secure = if crate::auth::secure_cookie_enabled() {
        "; Secure"
    } else {
        ""
    };
    format!(
        "auth_token={}; Path=/; Max-Age={}; HttpOnly; SameSite=Strict{secure}",
        value["token"].as_str().unwrap_or_default(),
        value["expires_in"]
            .as_i64()
            .unwrap_or(0)
            .clamp(0, security::SESSION_TTL_SECONDS)
    )
}

pub(crate) async fn session(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let actor = match security::authenticate(&state, &headers) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    response(async {
        let mode = security::auth_mode()?;
        let pool = security::pool(&state.db)?;
        let mut connection = pool.acquire().await?;
        let tx = connection.client_mut().transaction().await?;
        if let Some(hash) = actor.session_hash.as_deref() {
            security::current_session_expiry(&tx, &actor.id, hash).await?;
        }
        let row = tx.query_one("SELECT EXISTS(SELECT 1 FROM user_authenticators WHERE user_id=$1 AND state='active'),EXISTS(SELECT 1 FROM user_authenticators WHERE user_id=$1 AND state='pending')", &[&actor.id]).await?;
        let enabled: bool = row.get(0);
        let mfa_expiry = if let Some(hash) = actor.session_hash.as_deref() {
            security::mfa_assurance_expiry(&tx, &actor.id, hash).await.ok()
        } else { None };
        let effective_expiry = if let Some(hash) = actor.session_hash.as_deref() {
            security::sensitive_action_expiry(&tx, &actor.id, hash).await.ok()
        } else { None };
        let allowed = effective_expiry.is_some();
        let csrf = security::csrf_for_headers(&headers, &state.config.jwt_secret).ok();
        tx.commit().await?;
        Ok(json!({"authenticated":true,"requireLogin":true,"authMode":"cluster","id":actor.id,"role":actor.role,
            "security_mode":mode.as_str(),"mfa_required":mode==security::AuthMode::Mfa,
            "sensitive_actions_allowed":allowed,"sensitive_actions_expires_at":effective_expiry.filter(|_| allowed),
            "mfa_enabled":enabled,"mfa_pending":row.get::<_,bool>(1),"mfa_fresh":mfa_expiry.is_some(),
            "mfa_verified_at":actor.mfa_verified_at,"mfa_expires_at":mfa_expiry,
            "mfa_ttl_seconds":security::SESSION_TTL_SECONDS,"session_expires_at":actor.session_expires_at,"csrf_token":csrf}))
    }.await)
}

pub(crate) async fn logout(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let actor = match security::authenticate(&state, &headers) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    let mut result = response(
        async {
            let hash = actor.session_hash.context("user session required")?;
            let pool = security::pool(&state.db)?;
            let mut connection = pool.acquire().await?;
            let tx = connection.client_mut().transaction().await?;
            tx.execute(
                "UPDATE cluster_sessions SET revoked_at=now() WHERE id_hash=$1",
                &[&hash],
            )
            .await?;
            store::audit(&tx, &actor.id, &actor.id, "session.revoke").await?;
            tx.commit().await?;
            Ok(json!({"revoked":true}))
        }
        .await,
    );
    result.headers_mut().insert(
        header::SET_COOKIE,
        format!(
            "auth_token=; Path=/; Max-Age=0; HttpOnly; SameSite=Strict{}",
            if crate::auth::secure_cookie_enabled() {
                "; Secure"
            } else {
                ""
            }
        )
        .parse()
        .unwrap(),
    );
    result
}

// Kept as the shared caller-facing entry point for existing mutation handlers.
// The policy and persisted-session checks are centralized in cluster security.
pub(crate) async fn require_assurance(
    tx: &tokio_postgres::Transaction<'_>,
    user: &str,
    session: &str,
) -> Result<()> {
    security::sensitive_action_expiry(tx, user, session).await?;
    Ok(())
}

async fn link_telegram(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    super::telegram_setup::link(State(state), headers, Json(body)).await
}

async fn authorize_telegram(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let actor = match admin(&state, &headers) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    response(async {
        let session=actor.session_hash.context("persisted user session required")?;
        let telegram=body["telegram_user_id"].as_i64().filter(|id|*id>0).context("numeric ID required")?;
        let pool=security::pool(&state.db)?;let mut connection=pool.acquire().await?;let tx=connection.client_mut().transaction().await?;
        security::require_admin(&tx,&actor.id).await?;require_assurance(&tx,&actor.id,&session).await?;
        ensure!(tx.execute("UPDATE telegram_admins SET session_hash=$3 WHERE telegram_user_id=$1 AND user_id=$2 AND active", &[&telegram,&actor.id,&session]).await?==1,"linked Telegram actor required");
        let expires=security::sensitive_action_expiry(&tx,&actor.id,&session).await?;
        store::audit(&tx,&actor.id,&actor.id,"telegram.authorize").await?;tx.commit().await?;
        Ok(json!({"authorized":true,"expires_at":expires,"expires_in":(expires-chrono::Utc::now()).num_seconds().max(0)}))
    }.await)
}

pub(crate) async fn audit_log(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if let Err(error) = admin(&state, &headers) {
        return error;
    }
    response(async{let pool=security::pool(&state.db)?;let connection=pool.acquire().await?;
        Ok(json!({"events":connection.client().query("SELECT row_to_json(a)::text FROM audit_log a ORDER BY id DESC LIMIT 250", &[]).await?.iter().map(store::row_json).collect::<Result<Vec<_>>>()?}))
    }.await)
}

pub(crate) async fn boundary(
    State(state): State<AppState>,
    request: axum::http::Request<Body>,
    next: Next,
) -> Response {
    if state.db.pg_backend().is_none() {
        return next.run(request).await;
    }
    let headers = request.headers().clone();
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    let mutation = !matches!(method, Method::GET | Method::HEAD | Method::OPTIONS);
    let actor = security::resolve(&state.db, &state.config.jwt_secret, &headers).ok();
    let allowed = security::check_request_boundary(
        &state.db,
        &state.config.jwt_secret,
        &headers,
        mutation,
        &path,
    )
    .is_ok();
    let correlation = protocol::identifier();
    let audit_id = if mutation {
        let admission=async {
            let pool=security::pool(&state.db)?;let connection=pool.acquire().await?;
            let id=actor.as_ref().map(|actor|actor.id.as_str()).unwrap_or("anonymous");
            Ok::<i64,anyhow::Error>(connection.client().query_one("INSERT INTO audit_log(actor_user_id,actor_json,target,action,outcome,correlation_id,details_json) VALUES((SELECT id FROM users WHERE id=$1),jsonb_build_object('id',$1::text),$2,$3,'failure',$4,'{\"phase\":\"admitted\"}') RETURNING id", &[&id,&path,&format!("http.{}",method.as_str().to_ascii_lowercase()),&correlation]).await?.get(0))
        }.await;
        match admission {
            Ok(id) => Some(id),
            Err(_) => {
                return super::api::failure(StatusCode::SERVICE_UNAVAILABLE, "audit unavailable");
            }
        }
    } else {
        None
    };
    let mut response = if !allowed {
        super::api::failure(StatusCode::FORBIDDEN, "origin or CSRF forbidden")
    } else if method == Method::OPTIONS {
        StatusCode::NO_CONTENT.into_response()
    } else {
        next.run(request).await
    };
    for name in [
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        header::ACCESS_CONTROL_ALLOW_CREDENTIALS,
        header::ACCESS_CONTROL_ALLOW_METHODS,
        header::ACCESS_CONTROL_ALLOW_HEADERS,
    ] {
        response.headers_mut().remove(name);
    }
    if allowed {
        if let Some(origin) = headers.get(header::ORIGIN) {
            response
                .headers_mut()
                .insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin.clone());
            response.headers_mut().insert(
                header::ACCESS_CONTROL_ALLOW_CREDENTIALS,
                "true".parse().unwrap(),
            );
            response.headers_mut().insert(
                header::ACCESS_CONTROL_ALLOW_METHODS,
                "GET, POST, PUT, PATCH, DELETE, OPTIONS".parse().unwrap(),
            );
            response.headers_mut().insert(header::ACCESS_CONTROL_ALLOW_HEADERS,"authorization, content-type, x-csrf-token, idempotency-key, last-event-id, x-telegram-bot-api-secret-token".parse().unwrap());
            response
                .headers_mut()
                .append(header::VARY, "Origin".parse().unwrap());
        }
    }
    response
        .headers_mut()
        .insert("x-correlation-id", correlation.parse().unwrap());
    if let Some(audit_id) = audit_id {
        let status = response.status();
        let outcome = if status.is_success() {
            "success"
        } else if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
            "denied"
        } else {
            "failure"
        };
        let finished = async {
            let pool = security::pool(&state.db)?;
            let connection = pool.acquire().await?;
            connection
                .client()
                .execute(
                    "UPDATE audit_log SET outcome=$2,details_json='{}' WHERE id=$1",
                    &[&audit_id, &outcome],
                )
                .await?;
            Ok::<(), anyhow::Error>(())
        }
        .await;
        if finished.is_err() {
            return super::api::failure(StatusCode::SERVICE_UNAVAILABLE, "audit unavailable");
        }
    }
    response
}
