use super::{protocol, store::audit};
use crate::{db::Database, db_pg::PgLivePool, routes::AppState};
use anyhow::{Context, Result, ensure};
use axum::{
    http::{HeaderMap, header},
    response::Response,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use ring::{
    aead, hmac,
    rand::{SecureRandom, SystemRandom},
};
use serde_json::{Value, json};
use std::sync::Arc;

pub(crate) const SESSION_TTL_SECONDS: i64 = 48 * 60 * 60;
pub(crate) const MAX_AUTHENTICATORS: i64 = 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AuthMode {
    Mfa,
    Password,
}

impl AuthMode {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Mfa => "mfa",
            Self::Password => "password",
        }
    }
}

pub(crate) fn auth_mode() -> Result<AuthMode> {
    match std::env::var("FOREST_AUTH_MODE") {
        Err(std::env::VarError::NotPresent) => Ok(AuthMode::Mfa),
        Ok(value) if value == "mfa" => Ok(AuthMode::Mfa),
        Ok(value) if value == "password" => Ok(AuthMode::Password),
        _ => anyhow::bail!("invalid FOREST_AUTH_MODE: expected mfa or password"),
    }
}

pub(crate) fn mfa_expiry(
    enabled: bool,
    verified: Option<chrono::DateTime<chrono::Utc>>,
    expires: Option<chrono::DateTime<chrono::Utc>>,
) -> Option<chrono::DateTime<chrono::Utc>> {
    let now = chrono::Utc::now();
    enabled.then_some(())?;
    let (verified, expires) = verified.zip(expires)?;
    let end = std::cmp::min(
        expires,
        verified + chrono::Duration::seconds(SESSION_TTL_SECONDS),
    );
    (verified <= now && end > now).then_some(end)
}

// Snapshot check for API admission. Every persisted mutation repeats the check
// in its transaction, holding the user/session rows against credential changes.
pub(crate) fn sensitive_precheck(
    session: Option<&str>,
    expires: Option<chrono::DateTime<chrono::Utc>>,
    mfa_expires: Option<chrono::DateTime<chrono::Utc>>,
) -> Result<chrono::DateTime<chrono::Utc>> {
    let mode = auth_mode()?;
    ensure!(session.is_some(), "persisted user session required");
    let expires = expires
        .filter(|end| *end > chrono::Utc::now())
        .context("invalid session")?;
    match mode {
        AuthMode::Password => Ok(expires),
        AuthMode::Mfa => mfa_expires.context("fresh MFA required"),
    }
}

async fn session_assurance(
    tx: &tokio_postgres::Transaction<'_>,
    user: &str,
    session: &str,
) -> Result<(
    chrono::DateTime<chrono::Utc>,
    Option<chrono::DateTime<chrono::Utc>>,
)> {
    let row = tx.query_opt("SELECT floor(extract(epoch FROM s.expires_at))::bigint,floor(extract(epoch FROM s.mfa_verified_at))::bigint,EXISTS(SELECT 1 FROM user_authenticators a WHERE a.user_id=u.id AND a.state='active') FROM cluster_sessions s JOIN users u ON u.id=s.user_id WHERE s.id_hash=$1 AND s.user_id=$2 AND s.revoked_at IS NULL AND s.expires_at>now() AND u.status='active' FOR SHARE OF u,s", &[&session,&user]).await?.context("invalid session")?;
    let expires =
        chrono::DateTime::from_timestamp(row.get::<_, i64>(0), 0).context("invalid session")?;
    let verified = row
        .get::<_, Option<i64>>(1)
        .and_then(|at| chrono::DateTime::from_timestamp(at, 0));
    Ok((expires, mfa_expiry(row.get(2), verified, Some(expires))))
}

pub(crate) async fn mfa_assurance_expiry(
    tx: &tokio_postgres::Transaction<'_>,
    user: &str,
    session: &str,
) -> Result<chrono::DateTime<chrono::Utc>> {
    session_assurance(tx, user, session)
        .await?
        .1
        .context("fresh MFA required")
}

pub(crate) async fn current_session_expiry(
    tx: &tokio_postgres::Transaction<'_>,
    user: &str,
    session: &str,
) -> Result<chrono::DateTime<chrono::Utc>> {
    Ok(session_assurance(tx, user, session).await?.0)
}

pub(crate) async fn sensitive_action_expiry(
    tx: &tokio_postgres::Transaction<'_>,
    user: &str,
    session: &str,
) -> Result<chrono::DateTime<chrono::Utc>> {
    let mode = auth_mode()?;
    let (expires, mfa_expires) = session_assurance(tx, user, session).await?;
    match mode {
        AuthMode::Password => Ok(expires),
        AuthMode::Mfa => mfa_expires.context("fresh MFA required"),
    }
}

#[derive(Clone)]
pub struct Principal {
    pub id: String,
    pub role: String,
    pub(crate) session_hash: Option<String>,
    pub(crate) mfa_verified_at: Option<chrono::DateTime<chrono::Utc>>,
    pub(crate) session_expires_at: Option<chrono::DateTime<chrono::Utc>>,
    pub(crate) mfa_enabled: bool,
}

impl Principal {
    pub fn is_admin(&self) -> bool {
        self.role == "admin"
    }
    pub fn can_read_fleet(&self) -> bool {
        matches!(self.role.as_str(), "admin" | "operator")
    }
}

pub(crate) fn pool(db: &Database) -> Result<Arc<PgLivePool>> {
    db.pg_backend()
        .map(|backend| backend.cluster_pool())
        .context("cluster requires PostgreSQL")
}

pub(crate) fn claims(token: &str, secret: &str) -> Result<Value> {
    ensure!(!secret.is_empty() && token.len() <= 8192, "invalid session");
    let parts: Vec<_> = token.split('.').collect();
    ensure!(parts.len() == 3, "invalid session");
    let signature = URL_SAFE_NO_PAD.decode(parts[2])?;
    hmac::verify(
        &hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes()),
        format!("{}.{}", parts[0], parts[1]).as_bytes(),
        &signature,
    )
    .map_err(|_| anyhow::anyhow!("invalid session"))?;
    let header: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[0])?)?;
    let payload: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[1])?)?;
    let now = chrono::Utc::now().timestamp();
    ensure!(
        header["alg"] == "HS256"
            && payload["exp"].as_i64().is_some_and(|expiry| expiry > now)
            && payload["iat"].as_i64().is_some_and(|issued| issued <= now),
        "invalid session"
    );
    Ok(payload)
}

fn sign(payload: Value, secret: &str) -> String {
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
    let input = format!("{header}.{}", URL_SAFE_NO_PAD.encode(payload.to_string()));
    let signature = hmac::sign(
        &hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes()),
        input.as_bytes(),
    );
    format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature.as_ref()))
}

fn bootstrap(db: &Database, id: &str) -> Result<Principal> {
    let pool = pool(db)?;
    pool.execute("WITH inserted AS (INSERT INTO users(id) VALUES($1) ON CONFLICT DO NOTHING) INSERT INTO user_roles(user_id,role_id) VALUES($1,'admin') ON CONFLICT DO NOTHING".into(), vec![id.into()])?;
    let active = pool.query(
        "SELECT status='active' FROM users WHERE id=$1".into(),
        vec![id.into()],
    )?;
    ensure!(
        active.first().is_some_and(|row| row.get::<_, bool>(0)),
        "disabled actor"
    );
    Ok(Principal {
        id: id.into(),
        role: "admin".into(),
        session_hash: None,
        mfa_verified_at: None,
        session_expires_at: None,
        mfa_enabled: false,
    })
}

pub(crate) async fn bootstrap_session(state: &AppState) -> Result<Value> {
    let actor = bootstrap(&state.db, "admin:dashboard")?;
    issue_session(
        pool(&state.db)?.as_ref(),
        &actor.id,
        &state.config.jwt_secret,
    )
    .await
}

pub(crate) fn resolve(db: &Database, secret: &str, headers: &HeaderMap) -> Result<Principal> {
    if crate::auth::verify_admin_api_token(headers) {
        return bootstrap(db, "admin:token");
    }
    let token = crate::auth::extract_session_token(headers).context("authentication required")?;
    let payload = claims(&token, secret)?;
    ensure!(
        payload["forestSession"] == true && payload["authenticated"] == false,
        "invalid session class"
    );
    let id = payload["sub"].as_str().context("invalid session")?;
    let sid = payload["jti"].as_str().context("invalid session")?;
    session_principal(pool(db)?.as_ref(), id, &protocol::token_hash(sid))
}

pub(crate) fn session_principal(pool: &PgLivePool, user: &str, hash: &str) -> Result<Principal> {
    let rows = pool.query("SELECT r.name,floor(extract(epoch FROM s.mfa_verified_at))::bigint,floor(extract(epoch FROM s.expires_at))::bigint,EXISTS(SELECT 1 FROM user_authenticators a WHERE a.user_id=u.id AND a.state='active') FROM cluster_sessions s JOIN users u ON u.id=s.user_id JOIN user_roles ur ON ur.user_id=u.id JOIN roles r ON r.id=ur.role_id WHERE s.id_hash=$1 AND s.user_id=$2 AND s.revoked_at IS NULL AND s.expires_at>now() AND u.status='active' ORDER BY CASE r.name WHEN 'admin' THEN 0 WHEN 'operator' THEN 1 ELSE 2 END LIMIT 1".into(), vec![hash.into(), user.into()])?;
    let row = rows.first().context("invalid or revoked session")?;
    Ok(Principal {
        id: user.into(),
        role: row.get(0),
        session_hash: Some(hash.into()),
        mfa_verified_at: row
            .get::<_, Option<i64>>(1)
            .and_then(|time| chrono::DateTime::from_timestamp(time, 0)),
        session_expires_at: chrono::DateTime::from_timestamp(row.get::<_, i64>(2), 0),
        mfa_enabled: row.get(3),
    })
}

pub(crate) fn authenticate(state: &AppState, headers: &HeaderMap) -> Result<Principal, Response> {
    resolve(&state.db, &state.config.jwt_secret, headers).map_err(|_| {
        super::api::failure(
            axum::http::StatusCode::UNAUTHORIZED,
            "authentication required",
        )
    })
}

pub(crate) fn legacy_admin(db: &Database, secret: &str, headers: &HeaderMap) -> Result<()> {
    ensure!(resolve(db, secret, headers)?.is_admin(), "admin required");
    Ok(())
}

pub(crate) async fn issue_session(pool: &PgLivePool, user: &str, secret: &str) -> Result<Value> {
    ensure!(!secret.is_empty(), "session signing unavailable");
    let sid = protocol::identifier();
    let csrf = session_csrf(&sid, secret);
    let now = chrono::Utc::now().timestamp();
    let expires = now + SESSION_TTL_SECONDS;
    let mut connection = pool.acquire().await?;
    let tx = connection.client_mut().transaction().await?;
    ensure!(
        tx.query_opt(
            "SELECT id FROM users WHERE id=$1 AND status='active' FOR UPDATE",
            &[&user]
        )
        .await?
        .is_some(),
        "inactive user"
    );
    tx.execute("INSERT INTO cluster_sessions(id_hash,user_id,csrf_hash,expires_at) VALUES($1,$2,$3,to_timestamp($4::double precision))", &[&protocol::token_hash(&sid), &user, &protocol::token_hash(&csrf), &(expires as f64)]).await?;
    audit(&tx, user, user, "session.create").await?;
    tx.commit().await?;
    Ok(
        json!({"token":sign(json!({"authenticated":false,"forestSession":true,"sub":user,"jti":sid,"iat":now,"exp":expires}),secret),"csrf_token":csrf,"expires_in":SESSION_TTL_SECONDS,"expires_at_epoch":expires,"user_id":user}),
    )
}

fn session_csrf(sid: &str, secret: &str) -> String {
    URL_SAFE_NO_PAD.encode(
        hmac::sign(
            &hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes()),
            format!("forest-csrf:{sid}").as_bytes(),
        )
        .as_ref(),
    )
}

pub(crate) fn csrf_for_headers(headers: &HeaderMap, secret: &str) -> Result<String> {
    let token = crate::auth::extract_session_token(headers).context("session required")?;
    let payload = claims(&token, secret)?;
    if payload["forestSession"] == true {
        return Ok(session_csrf(
            payload["jti"].as_str().context("invalid session")?,
            secret,
        ));
    }
    Ok(protocol::token_hash(&token))
}

pub(crate) async fn oidc_session(state: &AppState, issuer: &str, subject: &str) -> Result<Value> {
    let pool = pool(&state.db)?;
    let user = bound_oidc_user(&pool, issuer, subject).await?;
    issue_session(&pool, &user, &state.config.jwt_secret).await
}

async fn bound_oidc_user(pool: &PgLivePool, issuer: &str, subject: &str) -> Result<String> {
    let connection = pool.acquire().await?;
    let row = connection.client().query_opt("SELECT i.user_id FROM cluster_identities i JOIN users u ON u.id=i.user_id WHERE i.issuer=$1 AND i.subject=$2 AND u.status='active'", &[&issuer, &subject]).await?.context("unbound SSO identity")?;
    Ok(row.get(0))
}

pub(crate) fn allowed_origin(headers: &HeaderMap, origin: &str) -> bool {
    if let Ok(configured) = std::env::var("ALLOWED_ORIGINS") {
        return configured.split(',').map(str::trim).any(|allowed| {
            !allowed.is_empty() && allowed != "*" && allowed == origin && valid_origin(allowed)
        });
    }
    super::api::same_origin(headers, origin)
}

fn valid_origin(origin: &str) -> bool {
    url::Url::parse(origin).is_ok_and(|url| {
        matches!(url.scheme(), "http" | "https")
            && url.username().is_empty()
            && url.password().is_none()
            && url.path() == "/"
            && url.query().is_none()
            && url.fragment().is_none()
            && url.origin().ascii_serialization() == origin
    })
}

pub(crate) fn check_boundary(
    db: &Database,
    secret: &str,
    headers: &HeaderMap,
    mutation: bool,
) -> Result<()> {
    if let Some(origin) = headers.get(header::ORIGIN) {
        ensure!(
            allowed_origin(headers, origin.to_str()?),
            "origin forbidden"
        );
    }
    if mutation && headers.contains_key(header::COOKIE) {
        ensure!(
            headers.contains_key(header::ORIGIN),
            "cookie mutation requires Origin"
        );
        let actor = resolve(db, secret, headers)?;
        if let Some(hash) = actor.session_hash {
            let csrf = headers
                .get("x-csrf-token")
                .context("CSRF token required")?
                .to_str()?;
            ensure!(
                pool(db)?
                    .query(
                        "SELECT 1 FROM cluster_sessions WHERE id_hash=$1 AND csrf_hash=$2".into(),
                        vec![hash.into(), protocol::token_hash(csrf).into()]
                    )?
                    .len()
                    == 1,
                "invalid CSRF token"
            );
        } else {
            let token =
                crate::auth::extract_session_token(headers).context("CSRF token required")?;
            let csrf = headers
                .get("x-csrf-token")
                .context("CSRF token required")?
                .to_str()?;
            ensure!(
                constant_eq(csrf.as_bytes(), protocol::token_hash(&token).as_bytes()),
                "invalid CSRF token"
            );
        }
    }
    Ok(())
}

pub(crate) fn check_request_boundary(
    db: &Database,
    secret: &str,
    headers: &HeaderMap,
    mutation: bool,
    path: &str,
) -> Result<()> {
    // Reauthentication must work with an expired cookie. Login still requires an
    // approved browser Origin, but has no existing session whose CSRF can match.
    if mutation && matches!(path, "/api/auth/login" | "/api/cluster/auth/login") {
        if let Some(origin) = headers.get(header::ORIGIN) {
            ensure!(
                allowed_origin(headers, origin.to_str()?),
                "origin forbidden"
            );
        }
        ensure!(
            !headers.contains_key(header::COOKIE) || headers.contains_key(header::ORIGIN),
            "cookie login requires Origin"
        );
        return Ok(());
    }
    check_boundary(db, secret, headers, mutation)
}

pub(crate) fn constant_eq(left: &[u8], right: &[u8]) -> bool {
    let key = hmac::Key::new(hmac::HMAC_SHA256, b"forest-constant-time-comparison");
    hmac::verify(&key, right, hmac::sign(&key, left).as_ref()).is_ok()
}

fn cipher() -> Result<aead::LessSafeKey> {
    let key = base64::engine::general_purpose::STANDARD
        .decode(std::env::var("FOREST_MFA_KEY_B64").context("MFA encryption key unavailable")?)?;
    Ok(aead::LessSafeKey::new(
        aead::UnboundKey::new(&aead::AES_256_GCM, &key)
            .map_err(|_| anyhow::anyhow!("invalid MFA encryption key"))?,
    ))
}

pub(crate) fn encrypt(user: &str, secret: &[u8]) -> Result<String> {
    let mut nonce = [0u8; 12];
    SystemRandom::new()
        .fill(&mut nonce)
        .map_err(|_| anyhow::anyhow!("random unavailable"))?;
    let mut bytes = secret.to_vec();
    cipher()?
        .seal_in_place_append_tag(
            aead::Nonce::assume_unique_for_key(nonce),
            aead::Aad::from(user.as_bytes()),
            &mut bytes,
        )
        .map_err(|_| anyhow::anyhow!("MFA encryption unavailable"))?;
    let mut output = nonce.to_vec();
    output.extend(bytes);
    Ok(URL_SAFE_NO_PAD.encode(output))
}

pub(crate) fn decrypt(user: &str, encrypted: &str) -> Result<Vec<u8>> {
    ensure!(encrypted.len() <= 512, "invalid encrypted MFA secret");
    let bytes = URL_SAFE_NO_PAD.decode(encrypted)?;
    ensure!(bytes.len() >= 28, "invalid encrypted MFA secret");
    let nonce: [u8; 12] = bytes[..12].try_into()?;
    let mut content = bytes[12..].to_vec();
    let secret = cipher()?
        .open_in_place(
            aead::Nonce::assume_unique_for_key(nonce),
            aead::Aad::from(user.as_bytes()),
            &mut content,
        )
        .map_err(|_| anyhow::anyhow!("invalid encrypted MFA secret"))?;
    Ok(secret.to_vec())
}

pub(crate) fn totp(secret: &[u8], counter: i64, digits: u32) -> String {
    let signature = hmac::sign(
        &hmac::Key::new(hmac::HMAC_SHA1_FOR_LEGACY_USE_ONLY, secret),
        &(counter as u64).to_be_bytes(),
    );
    let digest = signature.as_ref();
    let offset = (digest[digest.len() - 1] & 15) as usize;
    let number = u32::from_be_bytes(digest[offset..offset + 4].try_into().unwrap()) & 0x7fff_ffff;
    format!(
        "{:0width$}",
        number % 10u32.pow(digits),
        width = digits as usize
    )
}

pub(crate) fn base32(bytes: &[u8]) -> String {
    let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    let mut result = String::new();
    let mut buffer = 0u32;
    let mut bits = 0;
    for byte in bytes {
        buffer = (buffer << 8) | *byte as u32;
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            result.push(alphabet[((buffer >> bits) & 31) as usize] as char);
        }
    }
    if bits > 0 {
        result.push(alphabet[((buffer << (5 - bits)) & 31) as usize] as char);
    }
    result
}

pub(crate) async fn require_admin(tx: &tokio_postgres::Transaction<'_>, user: &str) -> Result<()> {
    ensure!(tx.query_opt("SELECT u.id FROM users u JOIN user_roles ur ON ur.user_id=u.id JOIN roles r ON r.id=ur.role_id WHERE u.id=$1 AND u.status='active' AND r.name='admin' FOR SHARE OF u", &[&user]).await?.is_some(), "persisted admin required");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc6238_sha1_vectors_and_base32_are_exact() {
        let secret = b"12345678901234567890";
        for (time, expected) in [
            (59, "94287082"),
            (1_111_111_109, "07081804"),
            (1_111_111_111, "14050471"),
            (1_234_567_890, "89005924"),
            (2_000_000_000, "69279037"),
            (20_000_000_000i64, "65353130"),
        ] {
            assert_eq!(totp(secret, time / 30, 8), expected);
        }
        assert_eq!(base32(secret), "GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ");
        assert!(constant_eq(b"same", b"same"));
        assert!(!constant_eq(b"same", b"same-more"));
    }

    #[test]
    fn session_signature_class_expiry_future_and_algorithm_fail_closed() {
        let now = chrono::Utc::now().timestamp();
        let payload = json!({"forestSession":true,"authenticated":false,"iat":now,"exp":now+60});
        let token = sign(payload.clone(), "fixture-secret");
        assert_eq!(claims(&token, "fixture-secret").unwrap(), payload);
        assert!(!crate::auth::verify_dashboard_jwt(&token, "fixture-secret"));
        assert!(claims(&token, "wrong-secret").is_err());
        assert!(
            claims(
                &sign(json!({"iat":now,"exp":now}), "fixture-secret"),
                "fixture-secret"
            )
            .is_err()
        );
        assert!(
            claims(
                &sign(json!({"iat":now+1,"exp":now+60}), "fixture-secret"),
                "fixture-secret"
            )
            .is_err()
        );
        assert!(claims("none.e30.", "fixture-secret").is_err());
    }

    #[tokio::test]
    async fn oidc_binding_uses_exact_issuer_and_subject_and_active_user() {
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            return;
        };
        let root =
            std::env::temp_dir().join(format!("forest-oidc-binding-{}", protocol::identifier()));
        std::fs::create_dir_all(&root).unwrap();
        let config = crate::config::Config {
            data_dir: root,
            ..Default::default()
        };
        let db = Database::open_postgres(&config, &url).unwrap();
        let pool = pool(&db).unwrap();
        pool.execute("INSERT INTO users(id,email) VALUES('first','same@first.test'),('second','same@second.test')".into(),vec![]).unwrap();
        pool.execute("INSERT INTO cluster_identities(issuer,subject,user_id) VALUES('https://first.test','shared','first'),('https://second.test','shared','second')".into(),vec![]).unwrap();
        assert_eq!(
            bound_oidc_user(&pool, "https://first.test", "shared")
                .await
                .unwrap(),
            "first"
        );
        assert_eq!(
            bound_oidc_user(&pool, "https://second.test", "shared")
                .await
                .unwrap(),
            "second"
        );
        assert!(
            bound_oidc_user(&pool, "https://evil.test", "shared")
                .await
                .is_err()
        );
        assert!(
            bound_oidc_user(&pool, "https://first.test/", "shared")
                .await
                .is_err()
        );
        assert!(
            bound_oidc_user(&pool, "https://first.test", "same@first.test")
                .await
                .is_err()
        );
        pool.execute(
            "UPDATE users SET status='disabled' WHERE id='first'".into(),
            vec![],
        )
        .unwrap();
        assert!(
            bound_oidc_user(&pool, "https://first.test", "shared")
                .await
                .is_err()
        );
        assert!(
            bound_oidc_user(&pool, "https://second.test", "shared")
                .await
                .is_ok()
        );
    }
}
