use super::{protocol, security, security_api::response, store};
use crate::routes::AppState;
use anyhow::{Context, Result, ensure};
use axum::{
    Json,
    extract::{Path, State},
    http::HeaderMap,
    response::Response,
};
use ring::rand::{SecureRandom, SystemRandom};
use serde_json::{Value, json};
use tokio_postgres::Transaction;

async fn lock_account(tx: &Transaction<'_>, user: &str, session: &str) -> Result<()> {
    ensure!(
        tx.query_opt(
            "SELECT id FROM users WHERE id=$1 AND status='active' FOR UPDATE",
            &[&user]
        )
        .await?
        .is_some(),
        "user unavailable"
    );
    security::current_session_expiry(tx, user, session).await?;
    Ok(())
}

async fn require_management(tx: &Transaction<'_>, user: &str, session: &str) -> Result<()> {
    let active: bool = tx
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM user_authenticators WHERE user_id=$1 AND state='active')",
            &[&user],
        )
        .await?
        .get(0);
    if active {
        security::sensitive_action_expiry(tx, user, session).await?;
    } else {
        security::auth_mode()?;
        security::current_session_expiry(tx, user, session).await?;
    }
    Ok(())
}

fn name(body: &Value) -> Result<&str> {
    let value = match body.get("name") {
        None => "Authenticator",
        Some(value) => value.as_str().context("invalid authenticator name")?,
    }
    .trim();
    ensure!(
        (1..=64).contains(&value.chars().count()) && !value.chars().any(char::is_control),
        "invalid authenticator name"
    );
    Ok(value)
}

fn selected_id(body: &Value) -> Result<Option<&str>> {
    body.get("authenticator_id")
        .map(|value| {
            value
                .as_str()
                .filter(|id| !id.is_empty() && id.len() <= 128)
                .context("authenticator unavailable")
        })
        .transpose()
}

pub(super) async fn enroll(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let actor = match security::authenticate(&state, &headers) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    response(async {
        let name = name(&body)?;
        let session = actor.session_hash.as_deref().context("user session required")?;
        let pool = security::pool(&state.db)?;
        let mut connection = pool.acquire().await?;
        let tx = connection.client_mut().transaction().await?;
        lock_account(&tx, &actor.id, session).await?;
        require_management(&tx, &actor.id, session).await?;
        let count: i64 = tx.query_one("SELECT count(*) FROM user_authenticators WHERE user_id=$1", &[&actor.id]).await?.get(0);
        ensure!(count < security::MAX_AUTHENTICATORS, "authenticator limit reached");
        let mut secret = [0u8; 20];
        SystemRandom::new().fill(&mut secret).map_err(|_| anyhow::anyhow!("random unavailable"))?;
        let encrypted = security::encrypt(&actor.id, &secret)?;
        let id = protocol::identifier();
        let row = tx.query_one("INSERT INTO user_authenticators(id,user_id,name,secret_enc,state) VALUES($1,$2,$3,$4,'pending') RETURNING created_at::text", &[&id,&actor.id,&name,&encrypted]).await?;
        store::audit(&tx, &actor.id, &id, "mfa.enroll").await?;
        tx.commit().await?;
        let secret = security::base32(&secret);
        let label = url::form_urlencoded::byte_serialize(format!("Forest:{}:{name}", actor.id).as_bytes()).collect::<String>();
        Ok(json!({"authenticator_id":id,"name":name,"state":"pending","created_at":row.get::<_,String>(0),
            "otpauth_uri":format!("otpauth://totp/{label}?secret={secret}&issuer=Forest&algorithm=SHA1&digits=6&period=30"),
            "secret":secret,"algorithm":"SHA1","digits":6,"period":30}))
    }.await)
}

pub(super) async fn list(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let actor = match security::authenticate(&state, &headers) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    response(async {
        let session = actor.session_hash.as_deref().context("user session required")?;
        let pool = security::pool(&state.db)?;
        let mut connection = pool.acquire().await?;
        let tx = connection.client_mut().transaction().await?;
        security::current_session_expiry(&tx, &actor.id, session).await?;
        let rows = tx.query("SELECT jsonb_build_object('id',id,'name',name,'state',state,'created_at',created_at,'confirmed_at',confirmed_at,'last_used_at',last_used_at)::text FROM user_authenticators WHERE user_id=$1 ORDER BY created_at,id LIMIT 10", &[&actor.id]).await?;
        let authenticators = rows.iter().map(store::row_json).collect::<Result<Vec<_>>>()?;
        tx.commit().await?;
        Ok(json!({"authenticators":authenticators,"max_authenticators":security::MAX_AUTHENTICATORS}))
    }.await)
}

pub(super) async fn confirm(
    state: State<AppState>,
    headers: HeaderMap,
    body: Json<Value>,
) -> Response {
    verify_request(state, headers, body, true).await
}

pub(super) async fn verify(
    state: State<AppState>,
    headers: HeaderMap,
    body: Json<Value>,
) -> Response {
    verify_request(state, headers, body, false).await
}

async fn verify_request(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
    confirmation: bool,
) -> Response {
    let actor = match security::authenticate(&state, &headers) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    response(async {
        let id = selected_id(&body)?;
        if confirmation { ensure!(id.is_some(), "pending authenticator ID required"); }
        let session = actor.session_hash.as_deref().context("user session required")?;
        let code = body["code"].as_str().unwrap_or_default();
        let (id, confirmed, expires) = verify_code(security::pool(&state.db)?.as_ref(), &actor.id, session, code, id, confirmation || body["enrollment"] == true).await?;
        Ok(json!({"verified":true,"authenticator_id":id,"confirmed":confirmed,"expires_at":expires,
            "expires_in":(expires-chrono::Utc::now()).num_seconds().max(0)}))
    }.await)
}

async fn denied(
    tx: Transaction<'_>,
    user: &str,
    window: i64,
    attempts: i32,
    message: &'static str,
) -> Result<(String, bool, chrono::DateTime<chrono::Utc>)> {
    tx.execute(
        "UPDATE users SET mfa_attempt_window=$2,mfa_attempts=$3 WHERE id=$1",
        &[&user, &window, &(attempts + 1)],
    )
    .await?;
    tx.execute("INSERT INTO audit_log(actor_user_id,actor_json,target,action,outcome,correlation_id) VALUES($1,jsonb_build_object('id',$1::text),$1,'mfa.verify','denied',$2)", &[&user,&protocol::identifier()]).await?;
    tx.commit().await?;
    anyhow::bail!(message)
}

async fn verify_code(
    pool: &crate::db_pg::PgLivePool,
    user: &str,
    session: &str,
    code: &str,
    selected: Option<&str>,
    enrollment: bool,
) -> Result<(String, bool, chrono::DateTime<chrono::Utc>)> {
    let mut connection = pool.acquire().await?;
    let tx = connection.client_mut().transaction().await?;
    lock_account(&tx, user, session).await?;
    security::auth_mode()?;
    let row = tx
        .query_one(
            "SELECT mfa_attempt_window,mfa_attempts FROM users WHERE id=$1",
            &[&user],
        )
        .await?;
    let window = chrono::Utc::now().timestamp() / 30;
    let attempts = if row.get::<_, i64>(0) == window {
        row.get::<_, i32>(1)
    } else {
        0
    };
    ensure!(attempts < 5, "MFA attempts exceeded");
    let entries = tx.query("SELECT id,secret_enc,state,counter FROM user_authenticators WHERE user_id=$1 ORDER BY created_at,id LIMIT 11", &[&user]).await?;
    ensure!(
        entries.len() <= security::MAX_AUTHENTICATORS as usize,
        "authenticator limit reached"
    );
    ensure!(!entries.is_empty(), "enroll MFA first");
    let active = entries
        .iter()
        .any(|row| row.get::<_, String>(2) == "active");
    // A legacy initial enrollment can omit its ID only when there is one
    // pending entry and no active entry. Active verification never promotes.
    let confirming = enrollment || (!active && selected.is_none());
    let state = if confirming { "pending" } else { "active" };
    let candidates = entries
        .iter()
        .filter(|row| {
            row.get::<_, String>(2) == state
                && selected.is_none_or(|id| row.get::<_, String>(0) == id)
        })
        .collect::<Vec<_>>();
    if confirming && selected.is_none() && candidates.len() != 1 {
        return denied(
            tx,
            user,
            window,
            attempts,
            "pending authenticator ID required",
        )
        .await;
    }
    if candidates.is_empty() {
        return denied(tx, user, window, attempts, "authenticator unavailable").await;
    }
    if confirming {
        require_management(&tx, user, session).await?;
    }
    if code.len() != 6 || !code.bytes().all(|byte| byte.is_ascii_digit()) {
        return denied(tx, user, window, attempts, "invalid MFA code").await;
    }
    let mut accepted = None;
    let mut replayed = false;
    let mut superseded = false;
    for row in candidates {
        let encrypted: String = row.get(1);
        let Ok(secret) = security::decrypt(user, &encrypted) else {
            continue;
        };
        let previous: i64 = row.get(3);
        for counter in window - 1..=window + 1 {
            if security::constant_eq(
                code.as_bytes(),
                security::totp(&secret, counter, 6).as_bytes(),
            ) {
                if counter > previous {
                    accepted = Some((row.get::<_, String>(0), counter));
                } else if counter == previous {
                    replayed = true;
                } else {
                    superseded = true;
                }
            }
        }
        if accepted.is_some() {
            break;
        }
    }
    let Some((id, counter)) = accepted else {
        return denied(
            tx,
            user,
            window,
            attempts,
            if replayed {
                "replayed MFA code"
            } else if superseded {
                "superseded MFA code"
            } else {
                "invalid MFA code"
            },
        )
        .await;
    };
    tx.execute("UPDATE user_authenticators SET state='active',counter=$2,confirmed_at=coalesce(confirmed_at,now()),last_used_at=now() WHERE id=$1 AND user_id=$3", &[&id,&counter,&user]).await?;
    tx.execute("UPDATE users SET mfa_enabled=true,mfa_authenticators_migrated=true,mfa_attempt_window=$2,mfa_attempts=0 WHERE id=$1", &[&user,&window]).await?;
    if confirming {
        tx.execute(
            "UPDATE cluster_sessions SET mfa_verified_at=NULL WHERE user_id=$1",
            &[&user],
        )
        .await?;
    }
    tx.execute(
        "UPDATE cluster_sessions SET mfa_verified_at=now() WHERE id_hash=$1 AND user_id=$2",
        &[&session, &user],
    )
    .await?;
    store::audit(
        &tx,
        user,
        &id,
        if confirming {
            "mfa.confirm"
        } else {
            "mfa.verify"
        },
    )
    .await?;
    let expires = security::mfa_assurance_expiry(&tx, user, session).await?;
    tx.commit().await?;
    Ok((id, confirming, expires))
}

pub(super) async fn remove(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let actor = match security::authenticate(&state, &headers) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    response(async {
        ensure!(id.len() <= 128, "authenticator unavailable");
        let session = actor.session_hash.as_deref().context("user session required")?;
        let pool = security::pool(&state.db)?;
        let mut connection = pool.acquire().await?;
        let tx = connection.client_mut().transaction().await?;
        lock_account(&tx, &actor.id, session).await?;
        require_management(&tx, &actor.id, session).await?;
        let row = tx.query_opt("DELETE FROM user_authenticators WHERE id=$1 AND user_id=$2 RETURNING state", &[&id,&actor.id]).await?.context("authenticator unavailable")?;
        let active: bool = tx.query_one("SELECT EXISTS(SELECT 1 FROM user_authenticators WHERE user_id=$1 AND state='active')", &[&actor.id]).await?.get(0);
        let changed_active = row.get::<_,String>(0) == "active";
        if changed_active {
            tx.execute("UPDATE cluster_sessions SET mfa_verified_at=NULL,revoked_at=CASE WHEN $2 THEN revoked_at ELSE coalesce(revoked_at,now()) END WHERE user_id=$1", &[&actor.id,&active]).await?;
        }
        tx.execute("UPDATE users SET mfa_enabled=$2,mfa_authenticators_migrated=true,mfa_secret_enc=NULL,mfa_pending_secret_enc=NULL,mfa_counter=-1 WHERE id=$1", &[&actor.id,&active]).await?;
        store::audit(&tx, &actor.id, &id, "mfa.remove").await?;
        tx.commit().await?;
        Ok(json!({"removed":true,"authenticator_id":id,"mfa_enabled":active,"assurance_invalidated":changed_active,"sessions_revoked":changed_active && !active}))
    }.await)
}

pub(super) async fn disable(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let actor = match security::authenticate(&state, &headers) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    response(async {
        let session = actor.session_hash.as_deref().context("session required")?;
        let pool = security::pool(&state.db)?;
        let mut connection = pool.acquire().await?;
        let tx = connection.client_mut().transaction().await?;
        lock_account(&tx, &actor.id, session).await?;
        require_management(&tx, &actor.id, session).await?;
        tx.execute("DELETE FROM user_authenticators WHERE user_id=$1", &[&actor.id]).await?;
        tx.execute("UPDATE users SET mfa_enabled=false,mfa_authenticators_migrated=true,mfa_secret_enc=NULL,mfa_pending_secret_enc=NULL,mfa_counter=-1,mfa_attempt_window=0,mfa_attempts=0 WHERE id=$1", &[&actor.id]).await?;
        tx.execute("UPDATE cluster_sessions SET revoked_at=coalesce(revoked_at,now()),mfa_verified_at=NULL WHERE user_id=$1", &[&actor.id]).await?;
        store::audit(&tx, &actor.id, &actor.id, "mfa.disable").await?;
        tx.commit().await?;
        Ok(json!({"disabled":true,"sessions_revoked":true}))
    }.await)
}
